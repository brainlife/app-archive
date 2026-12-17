"""Run legacy handlers with real filesystem tools and no AWS SDK access."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


SCRIPT = Path(os.environ.get('LEGACY_ARCHIVE_SCRIPT',
              str(Path(__file__).resolve().parents[1] / 'archive.py')))


class LegacyArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / 'input'
        self.source.mkdir()
        (self.source / 'track.trk').write_bytes(b'legacy tractogram')
        (self.source / '.sidecar').write_bytes(b'{}')
        self.mount = self.root / 'mount'
        self.mount.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(('AWS_', 'S3_'))}
        # If a legacy task attempts an SDK import, fail even if credentials happen
        # to exist on the test host. Isolated Zarr workers must not be launched.
        self.block = self.root / 'blocked-sdk'
        self.block.mkdir()
        (self.block / 'boto3.py').write_text('raise AssertionError("Legacy archive imported boto3")\n')
        self.env.update(BRAINLIFE_ARCHIVE_S5CMD='0', PYTHONPATH=str(self.block), PYTHONDONTWRITEBYTECODE='1',
                        AWS_EC2_METADATA_DISABLED='true',
                        AWS_SHARED_CREDENTIALS_FILE=str(self.root / 'no-credentials'),
                        AWS_CONFIG_FILE=str(self.root / 'no-config'),
                        BRAINLIFE_ARCHIVE_s3fs=str(self.mount),
                        BRAINLIFE_ARCHIVE_embargo=str(self.mount),
                        BRAINLIFE_ARCHIVE_osiris=str(self.mount))
        self.dataset = {'dataset_id': 'dataset', 'project': 'project',
                        'dir': str(self.source), 'storage': 's3fs'}

    def run_archive(self, datasets=None, success=True):
        (self.root / 'config.json').write_text(json.dumps({'datasets': datasets or [self.dataset]}))
        result = subprocess.run([sys.executable, str(SCRIPT)], cwd=self.root,
                                env=self.env, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        if success:
            return json.loads((self.root / 'product.json').read_text())

    def test_s3fs_directory_without_bucket_or_sdk(self):
        product = self.run_archive()
        destination = self.mount / 'archive/project/dataset'
        self.assertEqual((destination / 'track.trk').read_bytes(), b'legacy tractogram')
        self.assertEqual((destination / '.sidecar').read_bytes(), b'{}')
        self.assertEqual(product['dataset']['size'], 19)

    def test_s3_uri_still_uses_mount_without_sdk(self):
        mounted_source = self.mount / 'tasks/source/output'
        mounted_source.mkdir(parents=True)
        (mounted_source / 'nifti.nii').write_bytes(b'image')
        self.dataset['dir'] = 's3://brainlife/tasks/source/output'
        product = self.run_archive()
        self.assertEqual((self.mount / 'archive/project/dataset/nifti.nii').read_bytes(), b'image')
        self.assertEqual(product['dataset']['size'], 5)

    def test_embargo_files_override_and_optional(self):
        self.dataset.update(storage='s3fs-embargo',
                            files=[{'id': 'trk', 'filename': 'renamed.trk', 'required': True},
                                   {'id': 'missing', 'filename': 'optional'}],
                            files_override={'trk': 'track.trk'})
        product = self.run_archive()
        destination = self.mount / 'embargoed/project/dataset'
        self.assertEqual([p.name for p in destination.iterdir()], ['renamed.trk'])
        self.assertEqual(product['dataset']['size'], 17)

    def test_required_missing_file_still_fails(self):
        self.dataset['files'] = [{'id': 'missing', 'filename': 'missing', 'required': True}]
        self.run_archive(success=False)

    def test_empty_selection_preserves_existing_mount_and_tar_archives(self):
        (self.source / 'empty').mkdir()
        (self.source / 'empty/placeholder').touch()
        self.dataset.update(files=[{'id': 'folder', 'dirname': 'data'}],
                            files_override={'folder': 'empty'})
        for storage, destination in [('s3fs', 'archive/project/dataset/image.nii'),
                                     ('s3fs-embargo', 'embargoed/project/dataset/image.nii'),
                                     ('osiris', 'project/dataset.tar')]:
            with self.subTest(storage=storage):
                previous = self.mount / destination
                previous.parent.mkdir(parents=True)
                previous.write_bytes(b'original')
                self.dataset['storage'] = storage
                self.run_archive(success=False)
                self.assertFalse((self.root / 'product.json').exists())
                self.assertEqual(previous.read_bytes(), b'original')
                message = json.loads((self.root / 'archive-error.json').read_text())['message']
                self.assertIn('selected output is empty', message)

    def test_dot_override(self):
        self.dataset.update(files=[{'id': 'root', 'dirname': '.'}],
                            files_override={'root': '.'})
        self.assertEqual(self.run_archive()['dataset']['size'], 19)

    def test_local_tar_contains_hidden_files(self):
        self.dataset['storage'] = 'osiris'
        product = self.run_archive()
        path = self.mount / 'project/dataset.tar'
        with tarfile.open(path) as archive:
            self.assertEqual(set(archive.getnames()), {'track.trk', '.sidecar'})
            self.assertEqual(archive.extractfile('track.trk').read(), b'legacy tractogram')
        self.assertEqual(product['dataset']['size'], path.stat().st_size)

    def test_local_tar_legacy_file_override(self):
        self.dataset.update(storage='osiris',
                            files=[{'id': 'trk', 'filename': 'renamed.trk', 'required': True}],
                            files_override={'trk': 'track.trk'})
        self.run_archive()
        with tarfile.open(self.mount / 'project/dataset.tar') as archive:
            self.assertEqual(archive.getnames(), ['renamed.trk'])
            self.assertEqual(archive.extractfile('renamed.trk').read(), b'legacy tractogram')

    def test_multiple_legacy_datasets(self):
        other = dict(self.dataset, dataset_id='embargo', storage='s3fs-embargo')
        product = self.run_archive([self.dataset, other])
        self.assertEqual(product, {'dataset': {'size': 19}, 'embargo': {'size': 19}})

    def test_xnat_decryption_zip_and_http(self):
        calls = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass
            def respond(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                calls.append((self.command, self.path, self.headers.get('Authorization'), body))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{}')
            do_GET = do_PUT = do_POST = respond
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        key = self.root / 'key.pem'
        subprocess.run(['openssl', 'genrsa', '-out', str(key), '2048'], check=True, capture_output=True)
        encrypted = subprocess.run(['openssl', 'pkeyutl', '-encrypt', '-inkey', str(key)],
                                   input=b'secret', check=True, capture_output=True).stdout
        self.env['BRAINLIFE_CONFIGENCKEY'] = str(key)
        endpoint = 'http://127.0.0.1:' + str(server.server_port)
        self.dataset.update(storage='xnat', datatype_id='type', datatype_name='track',
                            create_date='2026-09-16T00:00:00Z', provURL=endpoint + '/provenance',
                            storage_config={'hostname': endpoint, 'token': 'token',
                                            'secretEnc': base64.b64encode(encrypted).decode(),
                                            'project': 'project', 'path': 'resources/DATA/files',
                                            'meta': {'subject': 'subject', 'session': 'session'}})
        self.run_archive()
        self.assertEqual([method for method, _, _, _ in calls], ['PUT', 'PUT', 'PUT', 'POST', 'GET', 'POST'])
        expected_auth = 'Basic ' + base64.b64encode(b'token:secret').decode()
        self.assertTrue(all(auth == expected_auth for method, _, auth, _ in calls if method != 'GET'))
        upload = next(body for method, _, _, body in calls if method == 'POST')
        self.assertIn(b'PK\x03\x04', upload)


if __name__ == '__main__':
    unittest.main()
