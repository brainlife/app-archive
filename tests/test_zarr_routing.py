import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import zarr_archive as archive


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.dataset = {'storage': 's3fs', 'dir': str(self.root)}

    def test_non_zarr_never_starts_worker_or_sdk(self):
        (self.root / 'track.trk').write_bytes(b'ordinary')
        with patch.object(archive, 's3_client', side_effect=AssertionError('SDK called')), \
             patch.object(archive.subprocess, 'run', side_effect=AssertionError('Worker started')):
            self.assertIsNone(archive.try_archive_zarr(self.dataset))

    def test_s3_detection_uses_mount_only_and_keeps_original_uri(self):
        self.dataset['dir'] = 's3://brainlife/tasks/id/vectors'
        path = self.root / 'tasks/id/vectors/nested'
        path.mkdir(parents=True)
        with patch.dict(os.environ, {'BRAINLIFE_ARCHIVE_s3fs': str(self.root)}), \
             patch.object(archive, 's3_client', side_effect=AssertionError('SDK called')):
            self.assertFalse(archive.is_zarr_dataset(self.dataset))
            (path / '.zgroup').write_text('{}')
            self.assertTrue(archive.is_zarr_dataset(self.dataset))
        self.assertEqual(self.dataset['dir'], 's3://brainlife/tasks/id/vectors')

    def test_unknown_missing_remote_preserves_legacy_route(self):
        self.dataset['dir'] = 's3://bucket/missing'
        with patch.dict(os.environ, {'BRAINLIFE_ARCHIVE_s3fs': str(self.root)}), \
             patch.object(archive, 's3_client', side_effect=AssertionError('SDK called')):
            self.assertIsNone(archive.try_archive_zarr(self.dataset))
        self.dataset['datatype_name'] = 'track/zarr-vectors'
        self.assertTrue(archive.is_zarr_dataset(self.dataset))

    def test_unselected_zarr_does_not_change_legacy_route(self):
        (self.root / '.zgroup').write_text('{}')
        (self.root / 'file').write_text('data')
        self.dataset['files'] = [{'id': 'data', 'filename': 'file'}]
        self.assertFalse(archive.is_zarr_dataset(self.dataset))
        self.dataset['files_override'] = {'data': 'store.zarr'}
        self.assertTrue(archive.is_zarr_dataset(self.dataset))

    def test_other_storage_is_never_rerouted(self):
        self.dataset.update(storage='xnat', datatype_name='zarr')
        self.assertFalse(archive.is_zarr_dataset(self.dataset))

    def test_symlink_cycle_and_absent_source_leave_legacy_behavior(self):
        (self.root / 'cycle').symlink_to(self.root)
        self.assertFalse(archive.is_zarr_dataset(self.dataset))
        self.dataset['dir'] = str(self.root / 'missing')
        self.assertFalse(archive.is_zarr_dataset(self.dataset))


if __name__ == '__main__':
    unittest.main()
