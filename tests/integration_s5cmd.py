"""Exercise the real archive entry point and s5cmd against local Moto S3."""

import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import boto3
from moto.server import ThreadedMotoServer


def main():
    if not shutil.which('s5cmd'):
        raise RuntimeError('Install s5cmd v2.3.0 and add it to PATH')
    logging.getLogger('werkzeug').setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f'http://{host}:{port}'
        client = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='testing',
                              aws_secret_access_key='testing', region_name='us-east-1')
        client.create_bucket(Bucket='archive-test')
        client.create_bucket(Bucket='source-test')
        script = Path(__file__).resolve().parents[1] / 'archive.py'
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(('AWS_', 'S3_'))}
        env.update(AWS_ACCESS_KEY_ID='testing', AWS_SECRET_ACCESS_KEY='testing',
                   AWS_REGION='us-east-1', AWS_DEFAULT_REGION='us-east-1',
                   AWS_EC2_METADATA_DISABLED='true', S3_ENDPOINT_URL=endpoint,
                   BRAINLIFE_ARCHIVE_S5CMD_WORKERS='4')
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / 'vectors'
            source.mkdir()
            files = {'store/.zgroup': b'{}', 'store/.zattrs': b'{"test":true}',
                     'store/array/.zarray': b'{}', 'store/array/0/0': b'chunk',
                     'a space "quote" [glob]* $name.json': b'sidecar',
                     'back`tick.json': b'literal', 'empty': b''}
            for name, content in files.items():
                path = source / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
            dataset = {'storage': 's3fs', 'project': 'project', 'dataset_id': 'local',
                       'datatype_name': 'track/zarr-vectors',
                       'dir': str(source), 'storage_config': {'bucket': 'archive-test',
                       'prefix': 'archive/project/local/'}}

            def run(config, success=True, expected=None):
                datasets = config if isinstance(config, list) else [config]
                (root / 'config.json').write_text(json.dumps({'datasets': datasets}))
                result = subprocess.run([sys.executable, str(script)], cwd=root, env=env,
                                        text=True, capture_output=True, timeout=90)
                if (result.returncode == 0) != success:
                    raise AssertionError(result.stdout + result.stderr)
                if success:
                    product = json.loads((root / 'product.json').read_text())
                    expected = expected or {config['dataset_id']: {'size': sum(map(len, files.values()))}}
                    assert product == expected, product
                else:
                    assert not (root / 'product.json').exists(), 'Stale success product remains'

            def verify(prefix):
                listed = client.list_objects_v2(Bucket='archive-test', Prefix=prefix)['Contents']
                assert {obj['Key'][len(prefix):] for obj in listed} == set(files)
                for name, content in files.items():
                    actual = client.get_object(Bucket='archive-test', Key=prefix + name)['Body'].read()
                    assert actual == content, name

            client.put_object(Bucket='archive-test', Key='archive/project/local/stale', Body=b'old')
            run(dataset)
            verify('archive/project/local/')
            run(dataset)  # Retry: no nested vectors directory or duplicate keys.
            verify('archive/project/local/')

            for name, content in files.items():
                client.put_object(Bucket='source-test', Key='tasks/id/vectors/' + name, Body=content)
            dataset.update(dir='s3://source-test/tasks/id/vectors', dataset_id='remote')
            dataset['storage_config']['prefix'] = 'archive/project/remote/'
            run(dataset)
            verify('archive/project/remote/')

            dataset.update(storage='s3fs-embargo', dataset_id='embargo')
            dataset['storage_config']['prefix'] = 'embargoed/project/embargo/'
            run(dataset)
            verify('embargoed/project/embargo/')

            # Mixed datatypes use the same verified transfer path.
            mixed_zarr = dict(dataset, dataset_id='mixed-zarr')
            mixed_zarr['storage_config'] = {'bucket': 'archive-test',
                                           'prefix': 'embargoed/project/mixed-zarr/'}
            legacy = {'storage': 's3fs', 'project': 'project', 'dataset_id': 'mixed-legacy',
                      'dir': str(source), 'files': [{'id': 'sidecar', 'filename': 'back`tick.json'}],
                      'storage_config': {'bucket': 'archive-test', 'prefix': 'archive/project/mixed-legacy/'}}
            env['BRAINLIFE_ARCHIVE_s3fs'] = str(root / 'legacy-mount')
            run([mixed_zarr, legacy], expected={
                'mixed-zarr': {'size': sum(map(len, files.values()))},
                'mixed-legacy': {'size': len(files['back`tick.json'])}})
            verify('embargoed/project/mixed-zarr/')
            assert client.get_object(Bucket='archive-test', Key='archive/project/mixed-legacy/back`tick.json')['Body'].read() == b'literal'

            # Ordinary datatype: overrides, optional fields, nested directories,
            # empty folders, and a literal glob in the source name.
            ordinary = root / 'ordinary'; ordinary.mkdir()
            (ordinary / 'actual [1]*.nii.gz').write_bytes(b'nifti bytes')
            (ordinary / 'folder').mkdir()
            (ordinary / 'folder/.hidden').write_bytes(b'hidden')
            (ordinary / 'folder/empty').mkdir()
            config = {'storage': 's3fs', 'project': 'project', 'dataset_id': 'ordinary',
                      'dir': str(ordinary), 'storage_config': {'bucket': 'archive-test',
                      'prefix': 'archive/project/ordinary/'},
                      'files': [{'id': 't1', 'filename': 't1.nii.gz', 'required': True},
                                {'id': 'folder', 'dirname': 'data', 'required': True},
                                {'id': 'optional', 'filename': 'absent'}],
                      'files_override': {'t1': 'actual [1]*.nii.gz', 'folder': 'folder'}}
            run(config, expected={'ordinary': {'size': 17}})
            rows = client.list_objects_v2(Bucket='archive-test', Prefix='archive/project/ordinary/')['Contents']
            assert {o['Key'] for o in rows} == {'archive/project/ordinary/t1.nii.gz',
                  'archive/project/ordinary/data/.hidden', 'archive/project/ordinary/data/empty/'}
            # Retry this same ordinary dataset via its explicitly mapped S3 mount.
            env['BRAINLIFE_ARCHIVE_S3FS_BUCKET'] = 'source-test'
            env['BRAINLIFE_ARCHIVE_s3fs'] = str(root / 'mount')
            for name, value in [('actual [1]*.nii.gz', b'nifti bytes'), ('folder/', b''), ('folder/.hidden', b'hidden'), ('folder/empty/', b'')]:
                client.put_object(Bucket='source-test', Key='tasks/ordinary/' + name, Body=value)
            config['dir'] = str(root / 'mount/tasks/ordinary')
            run(config, expected={'ordinary': {'size': 17}})
            assert client.get_object(Bucket='archive-test', Key='archive/project/ordinary/t1.nii.gz')['Body'].read() == b'nifti bytes'
            assert client.head_object(Bucket='archive-test', Key='archive/project/ordinary/data/')['ContentLength'] == 0
            # Required-file failure must not leave a previous success product.
            config['files'].append({'id': 'required', 'filename': 'absent', 'required': True})
            run(config, success=False)

            dataset['storage_config']['bucket'] = 'nonexistent-bucket'
            run(dataset, success=False)
            print('PASS: real s5cmd local upload, retry, S3 copy, embargo, mixed datatypes, legacy overrides, mounted sources, empty directories, exact contents, and failure/product handling')
    finally:
        server.stop()


if __name__ == '__main__':
    main()
