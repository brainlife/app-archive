import copy
import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import s3_archive as archive


class FakeS3:
    def __init__(self):
        self.data = {}
        self.deleted = []
        self.listings = []
        self.delete_error = False

    def get_paginator(self, name):
        assert name == 'list_objects_v2'
        return self

    def paginate(self, Bucket, Prefix):
        self.listings.append((Bucket, Prefix))
        rows = [{'Key': key, 'Size': len(value)} for (bucket, key), value in self.data.items()
                if bucket == Bucket and key.startswith(Prefix)]
        # Small pages deliberately exercise pagination.
        for offset in range(0, len(rows), 2):
            yield {'Contents': rows[offset:offset + 2]}

    def head_object(self, Bucket, Key):
        return {'ContentLength': len(self.data[Bucket, Key])}

    def copy_object(self, Bucket, Key, CopySource):
        self.data[Bucket, Key] = self.data[CopySource['Bucket'], CopySource['Key']]

    def put_object(self, Bucket, Key, Body):
        self.data[Bucket, Key] = Body

    def copy(self, source, bucket, key, Config):
        self.copy_object(bucket, key, source)

    def delete_objects(self, Bucket, Delete):
        if self.delete_error:
            return {'Errors': [{'Code': 'AccessDenied'}]}
        for item in Delete['Objects']:
            self.deleted.append(item['Key'])
            del self.data[Bucket, item['Key']]
        return {}


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / 'vectors'
        self.root.mkdir()
        self.dataset = {'storage': 's3fs', 'project': 'project', 'dataset_id': 'dataset',
                        'dir': str(self.root), 'storage_config': {'bucket': 'test',
                        'prefix': 'archive/project/dataset/'}}
        self.s3 = FakeS3()
        self.calls = []
        self.addCleanup(patch.stopall)
        patch.object(archive, 's3_client', return_value=self.s3).start()
        patch.object(archive.shutil, 'which', return_value='/bin/s5cmd').start()
        patch.object(archive.subprocess, 'run', side_effect=self.transfer).start()

    def write(self, name, content=b'chunk'):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def transfer(self, args, check):
        self.assertTrue(check)
        self.calls.append(args)
        for line in Path(args[-1]).read_text().splitlines():
            command, raw, *options, source, destination = shlex.split(line)
            self.assertEqual((command, raw), ('cp', '--raw'))
            content = (self.s3.data[archive.s3_parts(source)] if source.startswith('s3://')
                       else Path(source).read_bytes())
            self.s3.data[archive.s3_parts(destination)] = content

    def test_local_nested_zarr_and_sidecars_preserve_layout(self):
        self.write('store/.zgroup', b'{}')
        self.write('store/array/.zarray', b'{}')
        self.write('store/array/0/1', b'chunk')
        self.write('side car "[1]*$.json', b'abc')
        self.assertEqual(archive.archive_s3fs(self.dataset), 12)
        self.assertEqual(len(self.s3.data), 4)
        self.assertIn(('test', 'archive/project/dataset/store/array/0/1'), self.s3.data)
        self.assertIn(('test', 'archive/project/dataset/side car "[1]*$.json'), self.s3.data)

    def test_non_zarr_transfers_but_other_storage_does_not(self):
        self.write('track.trk')
        self.assertEqual(archive.archive_s3fs(self.dataset), 5)
        self.calls.clear()
        self.dataset['storage'] = 'osiris'
        self.write('.zgroup')
        self.assertIsNone(archive.archive_s3fs(self.dataset))
        self.assertFalse(self.calls)

    def test_v3_metadata_and_datatype_detection(self):
        self.write('zarr.json', b'{}')
        self.assertEqual(archive.archive_s3fs(self.dataset), 2)
        (self.root / 'zarr.json').unlink()
        self.write('chunk', b'a')
        for field, value in [('datatype_name', 'track/zarr-vectors'),
                             ('datatype', {'name': 'track/zarr-vectors'}),
                             ('datatype', 'track/zarr-vectors')]:
            dataset = copy.deepcopy(self.dataset)
            dataset[field] = value
            self.assertEqual(archive.archive_s3fs(dataset), 1)

    def test_legacy_override_required_optional_and_zip(self):
        self.write('actual.zip', b'zip')
        self.write('unselected', b'not archived')
        self.dataset.update(files=[{'id': 'store', 'filename': 'store.zarr.zip', 'required': True},
                                   {'id': 'optional', 'filename': 'missing'}],
                            files_override={'store': 'actual.zip'})
        self.assertEqual(archive.archive_s3fs(self.dataset), 3)
        self.assertEqual(list(self.s3.data), [('test', 'archive/project/dataset/store.zarr.zip')])
        self.dataset['files'][1]['required'] = True
        with self.assertRaises(FileNotFoundError):
            archive.archive_s3fs(self.dataset)

    def test_dot_override_and_embargo(self):
        self.write('actual/.zgroup', b'{}')
        self.write('excluded')
        self.dataset.update(storage='s3fs-embargo', files=[{'id': 'root', 'dirname': '.'}],
                            files_override={'root': 'actual'})
        self.dataset['storage_config']['prefix'] = 'embargoed/project/dataset/'
        self.assertEqual(archive.archive_s3fs(self.dataset), 2)
        self.assertEqual(list(self.s3.data), [('test', 'embargoed/project/dataset/.zgroup')])

    def test_remote_zarr_copied_without_mount_or_local_walk(self):
        self.dataset['dir'] = 's3://source/tasks/id/vectors'
        for name, content in [('.zgroup', b'{}'), ('array/0', b'xyz'), ('array/1', b'a')]:
            self.s3.data['source', 'tasks/id/vectors/' + name] = content
        self.s3.data['source', 'tasks/id/vectors-other/secret'] = b'leave alone'
        with patch.object(archive, 'local_entries', side_effect=AssertionError('must not use mount')):
            self.assertEqual(archive.archive_s3fs(self.dataset), 6)
        self.assertEqual(len([key for bucket, key in self.s3.data if bucket == 'test']), 3)

    def test_failure_preserves_partial_output_and_does_not_cleanup(self):
        self.write('.zgroup', b'{}')
        self.s3.data['test', 'archive/project/dataset/old'] = b'old'
        with patch.object(archive.subprocess, 'run', side_effect=subprocess.CalledProcessError(1, 's5cmd')):
            with self.assertRaises(subprocess.CalledProcessError):
                archive.archive_s3fs(self.dataset)
        self.assertFalse(self.s3.deleted)
        self.assertEqual(archive.archive_s3fs(self.dataset), 2)
        self.assertEqual(self.s3.deleted, ['archive/project/dataset/old'])

    def test_remote_space_keys_use_sdk_encoding(self):
        self.dataset['dir'] = 's3://source/tasks/a space/vectors'
        self.s3.data['source', 'tasks/a space/vectors/.zgroup'] = b'{}'
        self.assertEqual(archive.archive_s3fs(self.dataset), 2)
        self.assertFalse(self.calls)
        self.assertEqual(self.s3.data['test', 'archive/project/dataset/.zgroup'], b'{}')

    def test_missing_or_wrong_size_output_fails_verification(self):
        self.write('.zgroup', b'{}')
        with patch.object(archive.subprocess, 'run'):
            with self.assertRaisesRegex(RuntimeError, 'missing objects'):
                archive.archive_s3fs(self.dataset)
            self.s3.data['test', 'archive/project/dataset/.zgroup'] = b'wrong'
            with self.assertRaisesRegex(RuntimeError, 'size mismatch'):
                archive.archive_s3fs(self.dataset)

    def test_missing_binary_and_unsafe_destination_fail_before_transfer(self):
        self.write('.zarray', b'{}')
        with patch.object(archive.shutil, 'which', return_value=None):
            with self.assertRaisesRegex(RuntimeError, 'requires s5cmd'):
                archive.archive_s3fs(self.dataset)
        for prefix in ['', 'archive/project/', 'archive/project/other/', 'embargoed/project/dataset/']:
            self.dataset['storage_config']['prefix'] = prefix
            with self.assertRaises(ValueError):
                archive.archive_s3fs(self.dataset)
        self.assertFalse(self.calls)

    def test_path_escape_and_command_injection_rejected(self):
        self.dataset['files'] = [{'id': 'bad', 'dirname': '../outside'}]
        with self.assertRaises(ValueError):
            archive.archive_s3fs(self.dataset)
        self.dataset.pop('files')
        self.write('store.zarr/bad\ncp something', b'bad')
        with self.assertRaises(ValueError):
            archive.archive_s3fs(self.dataset)
        self.assertFalse(self.calls)

    def test_batches_and_cleanup_errors(self):
        self.write('.zgroup', b'{}')
        self.write('0', b'0')
        self.write('1', b'1')
        with patch.object(archive, 'BATCH_SIZE', 2):
            self.assertEqual(archive.archive_s3fs(self.dataset), 4)
        self.assertEqual(len(self.calls), 2)
        self.s3.data['test', 'archive/project/dataset/stale'] = b'x'
        self.s3.delete_error = True
        with self.assertRaisesRegex(RuntimeError, 'stale'):
            archive.archive_s3fs(self.dataset)

    def test_symlinks_are_followed_but_cycles_fail(self):
        self.write('.zgroup', b'{}')
        (self.root / 'alias').symlink_to(self.root / '.zgroup')
        self.assertEqual(archive.archive_s3fs(self.dataset), 4)
        (self.root / 'cycle').symlink_to(self.root)
        with self.assertRaisesRegex(ValueError, 'cycle'):
            archive.archive_s3fs(self.dataset)

    def test_empty_source_does_not_replace_a_previous_archive(self):
        previous = {('test', 'archive/project/dataset/old.nii'): b'old'}
        self.s3.data.update(previous)
        for source in ('empty root', 'nested directories', 'zero byte file'):
            with self.subTest(source=source):
                if source == 'nested directories':
                    (self.root / 'subdir').mkdir()
                if source == 'zero byte file':
                    self.write('empty.nii', b'')
                with self.assertRaises(archive.EmptyOutput):
                    archive.archive_s3fs(self.dataset)
                self.assertFalse(self.calls)
                self.assertEqual(self.s3.data, previous)

    def test_only_selected_files_count_toward_payload(self):
        self.write('unselected')
        self.write('actual', b'')
        self.dataset.update(files=[{'id': 'selected', 'filename': 'selected.nii'}],
                            files_override={'selected': 'actual'})
        with self.assertRaises(archive.EmptyOutput):
            archive.archive_s3fs(self.dataset)
        self.assertFalse(self.calls)
        self.assertFalse(self.s3.data)

    def test_remote_markers_and_empty_files_do_not_replace_embargoed_data(self):
        self.dataset.update(dir='s3://source/tasks/empty', storage='s3fs-embargo')
        self.dataset['storage_config']['prefix'] = 'embargoed/project/dataset/'
        self.s3.data.update({('test', 'embargoed/project/dataset/file.nii'): b'original',
                             ('source', 'tasks/empty/'): b'',
                             ('source', 'tasks/empty/subdir/'): b'',
                             ('source', 'tasks/empty/file.nii'): b''})
        previous = self.s3.data.copy()
        with self.assertRaises(archive.EmptyOutput):
            archive.archive_s3fs(self.dataset)
        self.assertFalse(self.calls)
        self.assertEqual(self.s3.data, previous)

    def test_empty_directory_markers_survive_local_and_remote(self):
        (self.root / 'empty').mkdir()
        self.write('image.nii', b'image')
        self.write('optional.txt', b'')
        self.assertEqual(archive.archive_s3fs(self.dataset), 5)
        self.assertIn(('test', 'archive/project/dataset/empty/'), self.s3.data)
        self.assertEqual(self.s3.data['test', 'archive/project/dataset/optional.txt'], b'')
        self.dataset['dir'] = 's3://source/tasks/empty'
        self.s3.data['source', 'tasks/empty/subdir/'] = b''
        self.s3.data['source', 'tasks/empty/image.nii'] = b'image'
        self.assertEqual(archive.archive_s3fs(self.dataset), 5)
        self.assertIn(('test', 'archive/project/dataset/subdir/'), self.s3.data)

    def test_renamed_remote_directory_keeps_its_root_marker(self):
        self.dataset.update(dir='s3://source/tasks/id',
                            files=[{'id': 'folder', 'dirname': 'renamed', 'required': True}],
                            files_override={'folder': 'original'})
        self.s3.data['source', 'tasks/id/original/'] = b''
        self.s3.data['source', 'tasks/id/original/data.nii'] = b'image'
        self.assertEqual(archive.archive_s3fs(self.dataset), 5)
        self.assertIn(('test', 'archive/project/dataset/renamed/'), self.s3.data)
        self.assertIn(('test', 'archive/project/dataset/renamed/data.nii'), self.s3.data)
        self.assertNotIn(('test', 'archive/project/dataset/renamed'), self.s3.data)

    def test_large_remote_object_uses_managed_multipart_copy(self):
        self.dataset['dir'] = 's3://source/tasks/ordinary'
        self.s3.data['source', 'tasks/ordinary/large.nii'] = b'large object'
        with patch.object(archive, 'MAX_SINGLE_COPY', 5), \
             patch.object(self.s3, 'copy', wraps=self.s3.copy) as managed:
            self.assertEqual(archive.archive_s3fs(self.dataset), 12)
            managed.assert_called_once()
            self.assertEqual(managed.call_args.kwargs['Config'].multipart_threshold, 5)
        self.assertFalse(self.calls)

    def test_overlap_and_invalid_ids_fail_before_write(self):
        self.dataset['dir'] = 's3://test/archive/project/dataset'
        self.s3.data['test', 'archive/project/dataset/data'] = b'content'
        with self.assertRaisesRegex(ValueError, 'overlap'):
            archive.archive_s3fs(self.dataset)
        self.assertFalse(self.calls)
        self.dataset['dir'] = str(self.root)
        self.write('file.nii')
        for field in ('project', 'dataset_id'):
            original = self.dataset[field]
            for value in ('', '.', '..', 'one/two'):
                self.dataset[field] = value
                with self.assertRaises(ValueError):
                    archive.archive_s3fs(self.dataset)
            self.dataset[field] = original
        self.assertFalse(self.calls)


if __name__ == '__main__':
    unittest.main()
