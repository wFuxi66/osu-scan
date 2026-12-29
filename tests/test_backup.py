import os
import tempfile
import unittest
from unittest import mock

import backup
import global_scan


class BackupTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.file = os.path.join(folder.name, 'b.json.gz')

    def test_what_is_saved_comes_back_with_the_boards_last(self):
        live = {'leaderboard': {'top_bns': [{'username': 'é'}]}, 'mappers': {'mappers': [1]}, 'mapper_years': {'a': 1}}
        with mock.patch.object(backup, 'load_from_firebase', side_effect=lambda path, **k: live.get(path)):
            self.assertTrue(backup.save(self.file))
        put = []
        with mock.patch.object(backup, 'save_to_firebase', side_effect=lambda data, path: put.append((path, data)) or True):
            self.assertTrue(backup.restore(self.file))
        self.assertEqual(dict(put), live)
        self.assertEqual([p for p, _ in put], ['mapper_years', 'mappers', 'leaderboard'])

    def test_a_failed_read_never_passes_for_a_backup(self):
        with mock.patch.object(backup, 'load_from_firebase', side_effect=OSError('down')):
            with self.assertRaises(OSError):
                backup.save(self.file)
        self.assertFalse(os.path.exists(self.file))

    def test_a_failed_write_stops_the_restore(self):
        with mock.patch.object(backup, 'load_from_firebase', return_value={'a': 1}):
            backup.save(self.file)
        with mock.patch.object(backup, 'save_to_firebase', return_value=False) as put:
            self.assertFalse(backup.restore(self.file))
        self.assertEqual(put.call_count, 1)

    def test_a_large_write_is_allowed(self):
        # 2026-12-29: replacing the nomination index was refused as too big for one request.
        with mock.patch.multiple(global_scan, FIREBASE_URL='https://example.invalid', FIREBASE_SECRET='s'), \
                mock.patch.object(global_scan.requests, 'put') as put:
            self.assertTrue(global_scan.save_to_firebase({'a': 1}, path='nomination_index'))
        self.assertIn('writeSizeLimit=unlimited', put.call_args.args[0])


if __name__ == '__main__':
    unittest.main()
