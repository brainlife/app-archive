import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import s3_archive as archive

class RoutingTests(unittest.TestCase):
    def test_zero_size_from_worker_is_not_a_success(self):
        def worker(args, **kwargs):
            Path(args[-1]).write_text(json.dumps({'size': 0}))
        with patch.object(archive.subprocess, 'run', side_effect=worker):
            with self.assertRaises(archive.EmptyOutput):
                archive.try_archive_s3fs({'storage': 's3fs', 'dir': 'output'})

    def test_all_s3fs_types_start_isolated_worker(self):
        def worker(args, **kwargs):
            Path(args[-1]).write_text(json.dumps({'size': 123}))
        for storage in ('s3fs', 's3fs-embargo'):
            with patch.object(archive.subprocess, 'run', side_effect=worker) as run:
                self.assertEqual(archive.try_archive_s3fs({'storage': storage, 'dir': 'no-zarr-markers'}), 123)
                run.assert_called_once()

    def test_other_storage_and_emergency_disable_keep_legacy(self):
        with patch.object(archive.subprocess, 'run', side_effect=AssertionError('worker')):
            for storage in ('xnat', 'osiris', 'ratar'):
                self.assertIsNone(archive.try_archive_s3fs({'storage': storage}))
            with patch.dict(os.environ, {'BRAINLIFE_ARCHIVE_S5CMD': '0'}):
                self.assertIsNone(archive.try_archive_s3fs({'storage': 's3fs'}))

    def test_explicit_mount_mapping_and_local_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); mount = root / 'mount'; mount.mkdir()
            link = root / 'link'; link.symlink_to(mount / 'tasks/id/output')
            with patch.dict(os.environ, {'BRAINLIFE_ARCHIVE_s3fs': str(mount),
                                         'BRAINLIFE_ARCHIVE_S3FS_BUCKET': 'source-bucket'}):
                self.assertEqual(archive.resolve_source(str(link)), 's3://source-bucket/tasks/id/output')
                local = str(root / 'mount-other/output')
                self.assertEqual(archive.resolve_source(local), local)
                self.assertEqual(archive.resolve_source('s3://other/tasks/id'), 's3://other/tasks/id')
                with self.assertRaises(ValueError):
                    archive.resolve_source(str(mount))
            with patch.dict(os.environ, {'BRAINLIFE_ARCHIVE_S3FS_BUCKET': ''}):
                self.assertEqual(archive.resolve_source(str(link)), str(link))
