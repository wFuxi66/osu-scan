"""Our totals against a dump of osu!, written the way mysqldump does."""
import io
import tarfile
import unittest
from datetime import datetime, timezone

import helpers  # noqa: F401, finds osuscan
from osuscan import check

MAPS = """CREATE TABLE `osu_beatmaps` (
  `beatmap_id` mediumint unsigned NOT NULL,
  `version` varchar(80) NOT NULL DEFAULT '',
  `approved` tinyint NOT NULL,
  `playcount` mediumint unsigned NOT NULL,
  PRIMARY KEY (`beatmap_id`)
);
INSERT INTO `osu_beatmaps` VALUES (1,'it\\'s (so), hard',1,5000),(2,'',4,70);
INSERT INTO `osu_beatmaps` VALUES (3,'a\\\\',2,900000);
"""
SETS = """CREATE TABLE `osu_beatmapsets` (
  `beatmapset_id` mediumint unsigned NOT NULL,
  `header_hash` binary(16) DEFAULT NULL,
  `favourite_count` mediumint unsigned NOT NULL
);
INSERT INTO `osu_beatmapsets` VALUES (10,_binary 'x\\0),(',12),(11,NULL,0);
"""


def dump():
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode='w:bz2') as tar:
        for name, text in (('osu_beatmaps.sql', MAPS), ('osu_beatmapsets.sql', SETS)):
            info = tarfile.TarInfo(f'2027_01_01_performance/{name}')
            info.size = len(text.encode())
            tar.addfile(info, io.BytesIO(text.encode()))
    data.seek(0)
    return data


class CheckTests(unittest.TestCase):
    def test_a_dump_is_read_whatever_the_names_hold(self):
        self.assertEqual(check.read_dump(dump()), {'plays': {1: 5000, 2: 70, 3: 900000}, 'ranked': [1, 3], 'favs': {10: 12, 11: 0}})

    def test_a_row_that_makes_no_sense_is_never_skipped(self):
        with self.assertRaises(ValueError):
            list(check.rows(MAPS.replace("'',4,70", "4,70"), 'beatmap_id'))

    def test_only_a_real_difference_is_a_problem(self):
        theirs = {'plays': {i: 10_000 for i in range(1000)}, 'ranked': list(range(1000)), 'favs': {}}
        ours = lambda **changed: {'plays': {str(i): 9_998 for i in range(1000)} | changed}
        self.assertEqual(check.problems(ours(), theirs), [])
        self.assertEqual(len(check.problems({'plays': {str(i): 9_900 for i in range(1000)}}, theirs)), 1)
        self.assertEqual(len(check.problems({'plays': {str(i): 10_000 for i in range(950)}}, theirs)), 1)
        crossed = {str(i): 12_000 if i % 2 else 8_000 for i in range(200)}       # wrong maps, right total
        self.assertEqual(len(check.problems(ours(**crossed), theirs)), 1)

    def test_a_new_year_that_did_not_start_or_did_not_start_from_nothing(self):
        at = lambda *when: datetime(*when, tzinfo=timezone.utc)
        self.assertIsNone(check.wrong_year(1_777_000_000, at(2026, 12, 30)))
        self.assertIsNone(check.wrong_year(2_000_000, at(2027, 1, 1, 9)))
        self.assertIsNone(check.wrong_year(40_000_000, at(2027, 1, 9)))
        self.assertIn('2027', check.wrong_year(0, at(2027, 1, 1, 9)))
        self.assertIn('2027', check.wrong_year(29_000_000_000, at(2027, 1, 1, 9)))
        self.assertIn('2027', check.wrong_year(3_000_000, at(2027, 2, 1)), 'it stopped')


if __name__ == '__main__':
    unittest.main()
