"""Mount-based Zarr detection followed by isolated direct S3 transfers."""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath


MARKERS = {'.zarray', '.zgroup', '.zmetadata', 'zarr.json'}
BATCH_SIZE = 10000


def is_zarr_dataset(dataset):
    """Best-effort routing using metadata and the existing mount, never AWS SDKs.

    Unknown or unreadable inputs retain the legacy handler. An explicit Zarr
    datatype/path can route without a mount; bare S3 prefixes need the mount
    for detection when their task config supplies no datatype name.
    """
    if dataset.get('storage') not in ('s3fs', 's3fs-embargo'):
        return False
    datatype = dataset.get('datatype')
    name = datatype.get('name', '') if isinstance(datatype, dict) else datatype
    if any('zarr' in str(value or '').lower()
           for value in (name, dataset.get('datatype_name'))):
        return True
    root = dataset.get('dir', '')
    if is_zarr_name(root):
        return True
    if root.startswith('s3://'):
        # Match the existing archive.py remapping exactly for inspection only.
        root = os.path.join(os.environ.get('BRAINLIFE_ARCHIVE_s3fs', '/mnt/s3fs'),
                            root.split('/', 3)[-1])
    definitions = dataset.get('files')
    paths = []
    if definitions is None:
        paths.append(root)
    else:
        for item in definitions:
            target = item.get('filename', item.get('dirname', ''))
            source = (dataset.get('files_override') or {}).get(item.get('id'), target)
            if is_zarr_name(target) or is_zarr_name(source):
                return True
            paths.append(os.path.join(root, source))
            if target == '.':
                break
    for path in paths:
        pending = [path]
        visited = set()
        while pending:
            folder = pending.pop()
            try:
                stat = os.stat(folder)
                identity = (stat.st_dev, stat.st_ino)
                if identity in visited:
                    continue
                visited.add(identity)
                with os.scandir(folder) as entries:
                    for entry in entries:
                        if is_zarr_name(entry.name):
                            return True
                        if entry.is_dir():
                            pending.append(entry.path)
            except OSError:
                # Detection must not replace legacy missing/optional-file behavior.
                continue
    return False


def try_archive_zarr(dataset):
    """Only selected Zarr work gets the isolated AWS SDK dependency path."""
    if not is_zarr_dataset(dataset):
        return None
    with tempfile.TemporaryDirectory(prefix='archive-zarr-job-') as temporary:
        config = os.path.join(temporary, 'dataset.json')
        result = os.path.join(temporary, 'result.json')
        with open(config, 'w') as output:
            json.dump(dataset, output)
        command = [sys.executable]
        environment = os.environ.copy()
        sdk = '/opt/archive-zarr-sdk'
        if os.path.isdir(sdk):
            # No SDK dependency can replace a package imported by archive.py.
            environment['PYTHONPATH'] = sdk
            command.append('-S')
        command.extend([os.path.abspath(__file__), config, result])
        subprocess.run(command, env=environment, check=True)
        with open(result) as output:
            size = json.load(output)['size']
        if type(size) is not int or size < 0:
            raise RuntimeError('Invalid size from Zarr archive worker')
        return size


def is_zarr_name(value):
    parts = str(value).lower().split('/')
    return any(p in MARKERS or p.endswith(('.zarr', '.zarr.zip')) for p in parts)


def s3_parts(uri):
    bucket, separator, key = uri.removeprefix('s3://').partition('/')
    if not uri.startswith('s3://') or not bucket or not separator or not key:
        raise ValueError('Expected an S3 URI with a bucket and nonempty key/prefix')
    return bucket, key


def s3_client():
    import boto3
    return boto3.client('s3', endpoint_url=os.environ.get('S3_ENDPOINT_URL'),
                        region_name=os.environ.get('AWS_REGION'))


def objects(client, bucket, prefix):
    for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get('Contents', [])


def safe_relative(value):
    path = PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or '\\' in value:
        raise ValueError('Archive file paths must be relative and cannot contain .. or backslashes')
    return '' if str(path) == '.' else str(path)


def selections(dataset):
    """Match the legacy files/overrides contract, including dot-directory selection."""
    if dataset.get('files') is None:
        return [('', '', True, True)]
    result = []
    for item in dataset['files']:
        name = safe_relative(item.get('filename', item.get('dirname', '')))
        override = (dataset.get('files_override') or {}).get(item['id'], name)
        source = safe_relative(override)
        if not name:
            return [(source, '', True, True)]
        result.append((source, name, 'dirname' in item, item.get('required', False)))
    return result


def local_entries(path, directory):
    if not path.exists():
        raise FileNotFoundError(path)
    if not directory:
        if not path.is_file():
            raise ValueError('Expected a regular file: ' + str(path))
        yield str(path), '', path.stat().st_size
        return
    if not path.is_dir():
        raise ValueError('Expected a directory: ' + str(path))
    # Follow staged links, but reject cycles rather than looping indefinitely.
    def walk(folder, relative, ancestors):
        stat = folder.stat()
        identity = (stat.st_dev, stat.st_ino)
        if identity in ancestors:
            raise ValueError('Directory symlink cycle: ' + str(folder))
        with os.scandir(folder) as entries:
            for entry in entries:
                rel = relative + entry.name
                if entry.is_dir():
                    yield from walk(Path(entry.path), rel + '/', ancestors | {identity})
                elif entry.is_file():
                    yield entry.path, rel, entry.stat().st_size
                else:
                    raise ValueError('Not a regular file: ' + entry.path)
    yield from walk(path, '', set())


def remote_entries(client, uri, directory):
    bucket, key = s3_parts(uri)
    if not directory:
        from botocore.exceptions import ClientError
        try:
            response = client.head_object(Bucket=bucket, Key=key)
        except ClientError as error:
            if error.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
                raise FileNotFoundError(uri) from error
            raise
        yield uri, '', response['ContentLength']
        return
    prefix = key.rstrip('/') + '/'
    found = False
    for obj in objects(client, bucket, prefix):
        if obj['Key'].endswith('/'):
            continue
        found = True
        yield 's3://' + bucket + '/' + obj['Key'], obj['Key'][len(prefix):], obj['Size']
    if not found:
        raise FileNotFoundError(uri)


def command_argument(value):
    # s5cmd run uses shell-style tokenization, but does not execute a shell.
    # Reject line breaks, which would create additional commands in the run file.
    if any(c in value for c in '\r\n\x00'):
        raise ValueError('Archive paths cannot contain line breaks or NUL')
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"') + '"'


def archive_zarr(dataset):
    """Return size on successful Zarr transfer, or None for the legacy route."""
    if dataset['storage'] not in ('s3fs', 's3fs-embargo'):
        return None
    source_root = dataset['dir'].rstrip('/')
    print('Inspecting archive output for Zarr: ' + source_root, flush=True)
    remote = source_root.startswith('s3://')
    client = s3_client() if remote else None
    detected = 'zarr' in str(dataset.get('datatype_name', '')).lower()
    datatype = dataset.get('datatype')
    if isinstance(datatype, dict):
        detected |= 'zarr' in str(datatype.get('name', '')).lower()
    elif isinstance(datatype, str):
        detected |= 'zarr' in datatype.lower()
    detected |= is_zarr_name(source_root)

    with tempfile.TemporaryDirectory(prefix='archive-zarr-') as temporary:
        # Keep millions of paths on disk rather than in Python memory.
        with sqlite3.connect(os.path.join(temporary, 'manifest.sqlite')) as manifest:
            manifest.execute('CREATE TABLE files (key TEXT PRIMARY KEY, source TEXT, size INTEGER, seen INTEGER DEFAULT 0)')
            manifest.execute('CREATE TABLE stale (key TEXT PRIMARY KEY)')
            for selected, name, directory, required in selections(dataset):
                source = source_root + ('/' + selected if selected else '')
                entries = (remote_entries(client, source, directory) if remote else
                           local_entries(Path(source).absolute(), directory))
                try:
                    for src, relative, size in entries:
                        key = '/'.join(p for p in (name, relative) if p)
                        safe_relative(key)
                        command_argument(src)
                        command_argument(key)
                        detected |= is_zarr_name(src) or is_zarr_name(key)
                        previous = manifest.execute('SELECT source, size FROM files WHERE key=?', (key,)).fetchone()
                        if previous and previous != (src, size):
                            raise ValueError('Conflicting archive file definitions: ' + key)
                        manifest.execute('INSERT OR IGNORE INTO files(key, source, size) VALUES (?, ?, ?)', (key, src, size))
                except FileNotFoundError:
                    if required:
                        raise
                    print('Optional archive source missing: ' + source, flush=True)
            if not detected:
                return None
            count, total = manifest.execute('SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files').fetchone()
            if not count:
                raise ValueError('Refusing to archive an empty Zarr dataset')
            executable = shutil.which('s5cmd')
            if not executable:
                raise RuntimeError('Zarr archiving requires s5cmd in the archive container')
            storage = dataset.get('storage_config') or {}
            bucket = storage.get('bucket')
            namespace = 'embargoed' if dataset['storage'] == 's3fs-embargo' else 'archive'
            expected = f"{namespace}/{dataset['project']}/{dataset['dataset_id']}/"
            safe_relative(expected)
            prefix = storage.get('prefix', expected)
            if not bucket or '/' in bucket or prefix != expected:
                raise ValueError('Zarr archive requires a bucket and the canonical dataset-scoped storage prefix')
            destination = f's3://{bucket}/{prefix}'
            command_argument(destination)
            if remote:
                src_bucket, src_key = s3_parts(source_root)
                if bucket == src_bucket and (prefix.startswith(src_key.rstrip('/') + '/') or
                                             (src_key.rstrip('/') + '/').startswith(prefix)):
                    raise ValueError('Source and archive prefixes must not overlap')
                if manifest.execute('SELECT 1 FROM files WHERE size > ? LIMIT 1', (5 * 1024**3,)).fetchone():
                    raise ValueError('s5cmd cannot copy S3 objects larger than 5 GiB; use another transfer route')
            client = client or s3_client()
            workers = int(os.environ.get('BRAINLIFE_ARCHIVE_S5CMD_WORKERS', '64'))
            if workers < 1:
                raise ValueError('BRAINLIFE_ARCHIVE_S5CMD_WORKERS must be positive')
            print(f'Zarr s5cmd archive: {count} files, {total} bytes -> {destination}', flush=True)
            cursor = manifest.execute('SELECT key, source FROM files ORDER BY key')
            completed = 0
            while True:
                batch = cursor.fetchmany(BATCH_SIZE)
                if not batch:
                    break
                commands = os.path.join(temporary, 'commands.txt')
                sdk_copies = []
                command_count = 0
                with open(commands, 'w') as output:
                    for key, src in batch:
                        if remote and ' ' in src:
                            # v2.3.0 QueryEscape encodes spaces as + in CopySource;
                            # some S3 endpoints interpret those as literal pluses.
                            # The SDK encodes CopySource correctly for these keys.
                            sdk_copies.append((key, src))
                            continue
                        output.write('cp --raw ' + command_argument(src) + ' ' + command_argument(destination + key) + '\n')
                        command_count += 1
                if command_count:
                    subprocess.run([executable, '--numworkers', str(workers), '--log', 'error', 'run', commands], check=True)
                if sdk_copies:
                    print(f'Copying {len(sdk_copies)} S3 keys containing spaces with SDK encoding', flush=True)
                    def copy_with_sdk(item):
                        key, src = item
                        src_bucket, src_key = s3_parts(src)
                        client.copy_object(Bucket=bucket, Key=prefix + key,
                                           CopySource={'Bucket': src_bucket, 'Key': src_key})
                    with ThreadPoolExecutor(max_workers=workers) as executor:
                        for _ in executor.map(copy_with_sdk, sdk_copies):
                            pass
                completed += len(batch)
                print(f'Zarr s5cmd copied {completed}/{count} files', flush=True)

            print('Verifying archive object keys and sizes through S3 listing', flush=True)
            for obj in objects(client, bucket, prefix):
                key = obj['Key'][len(prefix):]
                expected_size = manifest.execute('SELECT size FROM files WHERE key=?', (key,)).fetchone()
                if expected_size is None:
                    manifest.execute('INSERT INTO stale VALUES (?)', (obj['Key'],))
                elif expected_size[0] != obj['Size']:
                    raise RuntimeError('Archived object size mismatch: ' + key)
                else:
                    manifest.execute('UPDATE files SET seen=1 WHERE key=?', (key,))
            if manifest.execute('SELECT 1 FROM files WHERE seen=0 LIMIT 1').fetchone():
                raise RuntimeError('Archive verification failed: missing objects')
            # Preserve partial output on failure; remove stale keys only after all
            # expected files exist. Retries overwrite exact keys without nesting.
            stale = manifest.execute('SELECT key FROM stale')
            while True:
                batch = stale.fetchmany(1000)
                if not batch:
                    break
                response = client.delete_objects(Bucket=bucket, Delete={'Objects': [{'Key': row[0]} for row in batch], 'Quiet': True})
                if response.get('Errors'):
                    raise RuntimeError('Failed to remove stale archive objects')
            print(f'Zarr archive complete: {count} files, {total} bytes', flush=True)
            return total


if __name__ == '__main__':
    with open(sys.argv[1]) as config:
        size = archive_zarr(json.load(config))
    with open(sys.argv[2], 'w') as output:
        json.dump({'size': size}, output)
