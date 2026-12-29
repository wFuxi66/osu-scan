import os
import tempfile
import unittest
from unittest import mock

import backup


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


if __name__ == '__main__':
    unittest.main()
