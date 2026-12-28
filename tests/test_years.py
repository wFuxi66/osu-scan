import os
import unittest
from contextlib import ExitStack
from unittest import mock

os.environ.setdefault('OSU_CLIENT_ID', 'test-client')
os.environ.setdefault('OSU_CLIENT_SECRET', 'test-secret')

import app as web_app
import global_scan
import mapper_scan
import scan_logic


def bset(sid, host, date, diffs, status='ranked'):
    return {'id': sid, 'user_id': host, 'creator': f'Host{host}', 'status': status, 'ranked_date': date,
            'beatmaps': [{'id': sid * 10 + i, 'user_id': owners[0], 'mode': mode, 'status': status,
                          'playcount': 1, 'owners': [{'id': o} for o in owners]}
                         for i, (mode, *owners) in enumerate(diffs)]}


def sets():
    return [
        bset(1, 1, '2025-12-31T23:59:59Z', [('osu', 1), ('osu', 2)]),
        bset(2, 1, '2026-01-01T00:00:00Z', [('osu', 1), ('fruits', 2), ('fruits', 2)]),
        # A collab of the host with 3: the host's own map, and a guest difficulty of 3's.
        bset(3, 1, '2026-05-01T00:00:00Z', [('taiko', 1, 3)], 'approved'),
        # Every difficulty a guest's: still a set host 4 ranked.
        bset(4, 4, '2026-05-02T00:00:00Z', [('mania', 2)]),
        bset(5, 1, '2026-06-01T00:00:00Z', [('osu', 1), ('osu', 2)], 'loved'),
        bset(6, 1, '2026-06-01T00:00:00Z', [('osu', 1), ('osu', 2)], 'qualified'),
    ]


class CountYearsTests(unittest.TestCase):
    def test_counts_by_utc_year_and_leaves_loved_and_qualified_out(self):
        years = {}
        mapper_scan.count_years(sets(), years)
        self.assertEqual(years, {
            '2025': {'sets': 1, 'ranked': {1: {'osu': 1}}, 'gds': {2: {'osu': 1}}},
            '2026': {'sets': 3, 'ranked': {1: {'osu': 1, 'taiko': 1}, 4: {'mania': 1}},
                     'gds': {2: {'catch': 2, 'mania': 1}, 3: {'taiko': 1}}},
        })

    def test_rows_are_sorted_and_named(self):
        rows = global_scan.year_rows({1: {'osu': 1}, 2: {'osu': 1, 'taiko': 2}, 3: {'osu': 1}},
                                     {1: 'b', 2: 'z', 3: 'A'})
        self.assertEqual([r['username'] for r in rows], ['z', 'A', 'b'])
        self.assertEqual(rows[0], {'osu_id': 2, 'username': 'z', 'by_mode': {'osu': 1, 'taiko': 2}})


class HiddenSetTests(unittest.TestCase):
    """A set the search index hides is read once, then has to stay in its year."""

    def run_scan(self, cache, harvested, state=None, publish=True):
        stack = ExitStack()
        self.addCleanup(stack.close)
        row = {'profile_mapping_subs': 0, 'profile_ranked_sets': 3, 'profile_loved_sets': 0}
        asked = []

        def profiles(session, uids, *a, harvest=None, **k):
            asked.extend(uids)
            harvest.update({s['id']: s for s in harvested})
            return {uid: dict(row) for uid in uids}

        page = {'beatmapsets': [sets()[1], sets()[2]], 'cursor_string': None}
        for name, value in [('authenticate', 'token'), ('load_state', state), ('load_cache', cache),
                            ('fetch_page', (page, 'token')), ('corpus_total', 2),
                            ('detect_owners_mode', 'bulk'), ('load_from_firebase', {}),
                            ('publish_mapper_results', publish), ('due_for_recheck', False)]:
            patched = stack.enter_context(mock.patch.object(mapper_scan, name, return_value=value))
            if name == 'publish_mapper_results':
                published = patched
        stack.enter_context(mock.patch.object(mapper_scan, 'fetch_profile_counts', side_effect=profiles))
        stack.enter_context(mock.patch.object(
            mapper_scan, 'resolve_owners', side_effect=lambda s, bsets, *a, **k: {
                b['id']: [o['id'] for o in b['owners']] for x in bsets for b in x['beatmaps']}))
        saved = {}
        stack.enter_context(mock.patch.object(mapper_scan, 'save_state', side_effect=saved.update))
        for name in ['save_cache', 'clear_state']:
            stack.enter_context(mock.patch.object(mapper_scan, name))
        stack.enter_context(mock.patch.object(scan_logic, 'resolve_users_parallel', return_value={}))
        mapper_scan.run_mapper_scan()
        stack.close()
        return published.call_args.args[3]['years']['2026'], asked, saved

    def test_hidden_set_is_remembered_and_counted_once(self):
        cache = mapper_scan.new_cache()
        hidden = bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1), ('osu', 7)])
        first, _, _ = self.run_scan(cache, [hidden])
        again, asked, _ = self.run_scan(cache, [])
        self.assertEqual(first['total_sets'], 3)
        self.assertEqual(again['total_sets'], 3, 'the run that did not re-read the profile keeps it')
        self.assertEqual(again['ranked'][0]['by_mode'], {'osu': 2, 'taiko': 1})
        self.assertIn(7, [r['osu_id'] for r in again['gds']])
        self.assertNotIn(1, asked, 'nothing is missing any more, so the profile is not read again')

    def test_profile_with_more_sets_than_the_crawl_found_is_read_again(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [])
        _, asked, _ = self.run_scan(cache, [])
        self.assertIn(1, asked)

    def test_retry_after_a_failed_publish_does_not_count_twice(self):
        cache = mapper_scan.new_cache()
        hidden = bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1)])
        _, _, state = self.run_scan(cache, [hidden], publish=False)
        retried, _, _ = self.run_scan(cache, [], state=state)
        self.assertEqual(retried['total_sets'], 3)


class NominationYearTests(unittest.TestCase):
    def test_nominations_follow_the_year_the_set_ranked(self):
        bns = [{'osu_id': 10, 'username': 'One', 'modes': ['osu'], 'is_current': True}]
        stored = {}

        def save(data, path='leaderboard'):
            stored[path] = data
            return True

        with mock.patch.object(scan_logic, 'get_token', return_value='token'), \
                mock.patch.object(global_scan.bn_data, 'get_all_bns', return_value=bns), \
                mock.patch.object(global_scan, 'load_from_firebase', return_value={}), \
                mock.patch.object(global_scan, 'fetch_bn_nominations', return_value=sets()), \
                mock.patch.object(global_scan, 'save_to_firebase', side_effect=save), \
                mock.patch.object(global_scan.time, 'sleep'):
            global_scan.run_global_scan()
        self.assertEqual({y: s['noms'] for y, s in stored['bn_years']['years'].items()}, {
            '2025': [{'osu_id': 10, 'username': 'One', 'by_mode': {'osu': 1}}],
            '2026': [{'osu_id': 10, 'username': 'One', 'by_mode': {'osu': 3}}],
        })


class YearEndpointTests(unittest.TestCase):
    def setUp(self):
        web_app.GZIP_CACHE.clear()
        self.addCleanup(web_app.GZIP_CACHE.clear)
        self.client = web_app.app.test_client()
        self.store = {}
        patch = mock.patch.object(web_app, 'get_leaderboard_data', side_effect=self.store.get)
        self.load = patch.start()
        self.addCleanup(patch.stop)

    def test_merges_both_scans_and_notices_when_either_lands(self):
        self.store[web_app.next_path('mapper_years/years/2026')] = {
            'last_scan': 'b', 'total_sets': 3, 'ranked': [{'osu_id': 1}], 'gds': [{'osu_id': 2}]}
        self.assertEqual(self.client.get('/api/year/2026').get_json()['noms'], [])
        self.store[web_app.next_path('bn_years/years/2026')] = {'last_scan': 'a', 'noms': [{'osu_id': 3}]}
        self.assertEqual(self.client.get('/api/year/2026').get_json(), {
            'last_scan': ['b', 'a'], 'total_sets': 3,
            'ranked': [{'osu_id': 1}], 'gds': [{'osu_id': 2}], 'noms': [{'osu_id': 3}]})

    def test_page_opens(self):
        self.assertEqual(self.client.get('/years').status_code, 200)

    def test_empty_year_is_not_kept_by_browsers(self):
        r = self.client.get('/api/year/2026')
        self.assertIsNone(r.get_json())
        self.assertEqual(r.headers['Cache-Control'], 'no-store')

    def test_years_out_of_range_never_reach_the_store(self):
        for year in (2006, 9999):
            self.assertEqual(self.client.get(f'/api/year/{year}').status_code, 404)
        self.load.assert_not_called()


if __name__ == '__main__':
    unittest.main()
