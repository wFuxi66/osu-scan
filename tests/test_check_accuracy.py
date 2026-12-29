import unittest

import check_accuracy as check


class AccuracyCheckTests(unittest.TestCase):
    def test_flags_figures_that_drift_and_skips_hidden_accounts(self):
        rows = [{'osu_id': i, 'username': str(i), 'total': 50} for i in range(10)]
        for drifted, bad in ((1, []), (2, ['total'])):
            read = lambda uid: None if uid == 9 else {'nominated_beatmapset_count': 60 if uid < drifted else 51}
            results = check.compare(rows + [{**rows[0], 'osu_id': 10}], check.BN_FIELDS, read)
            self.assertEqual(results, [('total', 10, 10 - drifted)])
            self.assertEqual(check.failures(results), bad)

    def test_nothing_to_compare_is_a_failure(self):
        self.assertEqual(check.failures(check.compare([], check.BN_FIELDS, None)), ['total'])

    def test_counts_hosted_sets_our_totals_lack(self):
        row = {'profile_ranked_sets': 5, 'profile_loved_sets': 1}
        self.assertEqual(check.missing_sets([{**row, 'own_sets': 4}, {**row, 'own_sets': 7}, {'own_sets': 1}]), 2)


if __name__ == '__main__':
    unittest.main()
