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
        self.assertEqual(files_with(r'^\s*(import|from) (requests|urllib|http)\b'), {'osu.py', 'store.py', 'guild.py', 'check.py'})

    def test_which_status_counts_is_said_in_one_file(self):
        self.assertEqual(files_with(r"'(approved|graveyard)'"), {'rules.py'},
                         'use BOARDS, RANKED, NOMINATED or COUNTED from osuscan/rules.py')

    def test_what_a_deleted_account_is_called_is_said_in_one_file(self):
        # seed.py mends names that an earlier version had already lost.
        self.assertEqual(files_with(r'DeletedUser_|deleted user\]') - {'seed.py'}, {'rules.py'},
                         'use tells_name from osuscan/rules.py')

    def test_each_update_leads_to_the_next(self):
        def workflow(name):
            with open(os.path.join(ROOT, '.github', 'workflows', name), encoding='utf-8') as f:
                return f.read()
        update, wait = workflow('preprod_scan.yml'), workflow('next_update.yml')
        self.assertRegex(update, r"if: always\(\) && github\.ref_name == 'main'")
        self.assertIn('gh workflow run next_update.yml', update)
        self.assertIn('gh workflow run preprod_scan.yml', wait)
        self.assertIn('name: hourly', wait)
        for text in (update, wait):
            self.assertIn('workflow_dispatch', text)

    def test_the_phone_layout_starts_at_one_width(self):
        found = []
        for path in [*glob.glob(os.path.join(ROOT, 'static', '*.js')), os.path.join(ROOT, 'templates', 'style.css')]:
            with open(path, encoding='utf-8') as f:
                found += re.findall(r"(?:@media |matchMedia\(')\(max-width: (1\d{3})px\)", f.read())
        self.assertEqual((len(found), len(set(found))), (2, 1), found)


if __name__ == '__main__':
    unittest.main()
