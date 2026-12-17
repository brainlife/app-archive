import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import archive_errors as errors
import s3_archive

ROOT = Path(__file__).resolve().parents[1]


class ErrorTests(unittest.TestCase):
    def test_known_and_unknown_messages(self):
        cases = [(errors.MissingOutput('/private/task/expected'), 'expected output "expected"'),
                 (errors.EmptyOutput('/private/task/output'), 'selected output is empty'),
                 (PermissionError('secret path'), 'could not be accessed'),
                 (TimeoutError('private endpoint'), 'interrupted or timed out'),
                 (subprocess.CalledProcessError(1, ['secret command']), 'transfer did not complete'),
                 (RuntimeError('Archive verification failed: missing objects'), 'did not pass verification'),
                 (RuntimeError('private technical details'), 'failed unexpectedly')]
        for error, expected in cases:
            with self.subTest(error=error), patch.dict(os.environ, {'TASK_ID': 'task-123'}):
                message = errors.explain(error)
                self.assertIn(expected, message)
                self.assertIn('task-123', message)
                self.assertNotIn('secret', message)
                self.assertNotIn('private', message)

    def test_worker_crash_uses_safe_fallback(self):
        with patch.object(s3_archive.subprocess, 'run', side_effect=subprocess.CalledProcessError(9, ['worker'])):
            with self.assertRaisesRegex(errors.ArchiveFailure, 'failed unexpectedly'):
                s3_archive.try_archive_s3fs({'storage': 's3fs'})

    def test_empty_output_through_worker_clears_stale_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'output').mkdir()
            (root / 'config.json').write_text(json.dumps({'datasets': [{
                'dir': './output', 'storage': 's3fs', 'dataset_id': 'test', 'project': 'test'}]}))
            (root / 'product.json').write_text('{"stale": true}')
            run = subprocess.run([sys.executable, str(ROOT / 'archive.py')], cwd=tmp,
                                 env=dict(os.environ, TASK_ID='task-123', BRAINLIFE_ARCHIVE_S5CMD='1'),
                                 capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertFalse((root / 'product.json').exists())
            message = json.loads((root / 'archive-error.json').read_text())['message']
            self.assertIn('selected output is empty', message)
            self.assertIn('task-123', message)
            self.assertNotIn(tmp, message)

    def test_actual_missing_output_through_parent_and_worker(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'config.json').write_text(json.dumps({'datasets': [{
                'dir': './standard_nonlin_warp_input', 'storage': 's3fs',
                'dataset_id': 'test', 'project': 'test'}]}))
            (root / 'product.json').write_text('{"stale": true}')
            (root / 'archive-debug.txt').write_text('stale diagnostics')
            run = subprocess.run([sys.executable, str(ROOT / 'archive.py')], cwd=tmp,
                                 env=dict(os.environ, TASK_ID='task-123'), capture_output=True, text=True)
            self.assertNotEqual(run.returncode, 0)
            self.assertIn('expected output "standard_nonlin_warp_input" is missing', run.stderr)
            self.assertNotIn('CalledProcessError', run.stderr)
            self.assertNotIn('Traceback', run.stderr)
            self.assertFalse((root / 'product.json').exists())
            details = (root / 'archive-debug.txt').read_text()
            self.assertIn('Traceback', details)
            self.assertIn('standard_nonlin_warp_input', details)
            self.assertNotIn('stale diagnostics', details)
            self.assertIn('task-123', json.loads((root / 'archive-error.json').read_text())['message'])
