"""Rules that were once written in several files, and then fixed in only one of them."""
import glob
import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def files_with(pattern):
    found = set()
    for path in [*glob.glob(os.path.join(ROOT, '*.py')), *glob.glob(os.path.join(ROOT, 'osuscan', '*.py'))]:
        with open(path, encoding='utf-8') as f:
            if re.search(pattern, f.read(), re.MULTILINE):
                found.add(os.path.basename(path))
    return found


class OnePlaceTests(unittest.TestCase):
    def test_osu_is_asked_in_one_file(self):
        self.assertEqual(files_with(r'osu\.ppy\.sh/|/api/v2|Retry-After|client_secret'), {'osu.py'},
                         'ask osu! through osuscan/osu.py: it keeps the limit and tells an error from an answer')

    def test_nothing_else_opens_a_connection(self):
        self.assertEqual(files_with(r'^\s*(import|from) (requests|urllib|http)\b'), {'osu.py', 'store.py', 'guild.py'})

    def test_which_status_counts_is_said_in_one_file(self):
        self.assertEqual(files_with(r"'(approved|graveyard)'"), {'rules.py'},
                         'use BOARDS, RANKED, NOMINATED or COUNTED from osuscan/rules.py')


if __name__ == '__main__':
    unittest.main()
