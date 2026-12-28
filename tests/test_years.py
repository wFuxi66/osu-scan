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
        # Three guest difficulties by 2 on one set: one set guested on, filed where most of them are.
        bset(2, 1, '2026-01-01T00:00:00Z', [('osu', 1), ('osu', 2), ('fruits', 2), ('fruits', 2)]),
        # A collab of the host with 3: the host's own map, and a guest difficulty of 3's.
        bset(3, 1, '2026-05-01T00:00:00Z', [('taiko', 1, 3)], 'approved'),
        # Every difficulty a guest's: still a set host 4 ranked.
        bset(4, 4, '2026-05-02T00:00:00Z', [('mania', 2)]),
        bset(5, 1, '2026-06-01T00:00:00Z', [('osu', 1), ('osu', 2)], 'loved'),
        bset(6, 1, '2026-06-01T00:00:00Z', [('osu', 1), ('osu', 2)], 'qualified'),
    ]


class YearTallyTests(unittest.TestCase):
    def test_counts_sets_by_utc_year_and_leaves_loved_and_qualified_out(self):
        stats = mapper_scan.new_stats()
        mapper_scan.aggregate_page(sets(), stats, {})
        tallied = {y: {k: v for k, v in t.items() if k != 'art'} for y, t in stats['years'].items()}
        self.assertEqual(tallied, {
            '2025': {'sets': 1, 'ranked': {1: {'osu': 1}}, 'gds': {2: {'osu': 1}}},
            '2026': {'sets': 3, 'ranked': {1: {'osu': 1, 'taiko': 1}, 4: {'mania': 1}},
                     'gds': {2: {'catch': 1, 'mania': 1}, 3: {'taiko': 1}}},
        })

    def test_rows_are_sorted_and_named(self):
        rows = global_scan.year_rows({1: {'osu': 1}, 2: {'osu': 1, 'taiko': 2}, 3: {'osu': 1}, 4: {'osu': 1}},
                                     {1: 'B', 2: 'z', 3: 'a'})
        self.assertEqual([r['username'] for r in rows], ['z', 'a', 'B', 'Unknown_4'])
        self.assertEqual(rows[0], {'osu_id': 2, 'username': 'z', 'by_mode': {'osu': 1, 'taiko': 2}})

    def test_every_year_is_published_and_stamped_even_when_empty(self):
        built = mapper_scan.build_years({'2009': {**mapper_scan.new_year(), 'sets': 1, 'ranked': {1: {'osu': 1}}}},
                                        {1: 'One'}, '2010-01-01T00:00:01')
        self.assertEqual(list(built['years']), ['2007', '2008', '2009', '2010'])
        self.assertEqual(built['years']['2010'],
                         {'last_scan': '2010-01-01T00:00:01', 'published': None, 'total_sets': 0, 'ranked': [], 'gds': []})
        self.assertEqual(built['years']['2009']['ranked'][0]['username'], 'One')


class CountingRuleTests(unittest.TestCase):
    def test_graveyard_difficulty_in_a_loved_set_counts_nowhere(self):
        loved = bset(1, 1, '2026-01-01T00:00:00Z', [('osu', 1), ('osu', 2), ('osu', 3)], 'loved')
        loved['beatmaps'][2]['status'] = 'graveyard'
        stats = mapper_scan.new_stats()
        mapper_scan.aggregate_page([loved], stats, {})
        self.assertEqual(mapper_scan.credited_ids(stats), {1, 2})
        self.assertEqual({k: dict(stats[k]['pc']) for k in mapper_scan.BUCKETS if stats[k]['pc']},
                         {('loved', 'own'): {1: 1}, ('loved', 'guest'): {2: 1}})
        self.assertEqual([g['mapper_id'] for g in scan_logic.process_set(loved, 1)], [2])

    def test_cover_is_the_most_played_set_and_never_an_explicit_one(self):
        pages = [{**bset(i, 1, '2026-01-01T00:00:00Z', [('osu', 1), ('osu', 2)]),
                  'title': f't{i}', 'artist': 'a', 'play_count': plays, 'nsfw': nsfw}
                 for i, plays, nsfw in ((1, 5, False), (2, 50, False), (3, 500, True))]
        stats = mapper_scan.new_stats()
        mapper_scan.aggregate_page(pages, stats, {})
        year = mapper_scan.build_years(stats['years'], {}, '2026-12-01')['years']['2026']
        self.assertEqual([year[b][0]['map'] for b in ('ranked', 'gds')], [[2, 't2', 'a']] * 2)
        self.assertEqual(global_scan.most_played(pages), [2, 't2', 'a'])
        self.assertIsNone(global_scan.most_played(pages[2:]))


class ProfileReadTests(unittest.TestCase):
    def read(self, answers, **kwargs):
        asked = []

        def get(session, url, headers, params=None, deadline=None, missing=None):
            path = url.split('/users/')[1]
            asked.append(path)
            answer = answers.get(path, missing)
            return answer if answer is missing or answer is None else mock.Mock(json=lambda: answer)

        with mock.patch.object(mapper_scan, 'get', side_effect=get):
            return mapper_scan.fetch_profile_counts(None, [1], 'token', **kwargs), asked

    PROFILE = {'ranked_beatmapset_count': 2, 'loved_beatmapset_count': 0,
               'guest_beatmapset_count': 0, 'mapping_follower_count': 9}
    ROW = {'profile_ranked_sets': 2, 'profile_ranked_by_mode': {'osu': 2}, 'profile_mapping_subs': 1}

    def test_unchanged_counts_cost_one_request_and_still_refresh_subscribers(self):
        rows, asked = self.read({'1': self.PROFILE}, cached={1: self.ROW})
        self.assertEqual(asked, ['1'])
        self.assertEqual((rows[1]['profile_mapping_subs'], rows[1]['profile_ranked_by_mode']), (9, {'osu': 2}))

    def test_moved_count_opens_the_listing(self):
        _, asked = self.read({'1': self.PROFILE, '1/beatmapsets/ranked': []},
                             cached={1: {**self.ROW, 'profile_ranked_sets': 3}})
        self.assertIn('1/beatmapsets/ranked', asked)

    def test_hidden_account_is_told_from_a_failed_read(self):
        for answers, expected in (({}, {1}), ({'1': None}, set())):
            gone = set()
            rows, _ = self.read(answers, gone=gone)
            self.assertEqual((rows, gone), ({}, expected))


class HiddenSetTests(unittest.TestCase):
    """A set the search index hides is read off a profile once, then has to stay counted."""

    ROW = {'profile_mapping_subs': 0, 'profile_ranked_sets': 2, 'profile_loved_sets': 1}

    def run_scan(self, cache, harvested, state=None, publish=True, row=None, due=False, mode='bulk', names=None,
                 restricted=frozenset()):
        stack = ExitStack()
        self.addCleanup(stack.close)
        asked = []

        def profiles(session, uids, *a, harvest=None, gone=None, **k):
            asked.extend(uids)
            gone.update(set(uids) & restricted)
            uids = [u for u in uids if u not in restricted]
            harvest.update({s['id']: s for s in harvested})
            return {uid: dict(row or self.ROW) for uid in uids}

        page = {'beatmapsets': [sets()[1], sets()[2]], 'cursor_string': None}
        # As the search answers: one stored author per difficulty, collaborators only in the lookup.
        authors = {b['id']: [o['id'] for o in b.pop('owners')]
                   for s in page['beatmapsets'] + harvested for b in s['beatmaps']}
        for name, value in [('authenticate', 'token'), ('load_state', state), ('load_cache', cache),
                            ('fetch_page', (page, 'token')), ('corpus_total', 2),
                            ('detect_owners_mode', mode), ('load_from_firebase', {}),
                            ('resolve_owners', authors), ('publish_mapper_results', publish),
                            ('due_for_recheck', due)]:
            patched = stack.enter_context(mock.patch.object(mapper_scan, name, return_value=value))
            if name == 'publish_mapper_results':
                published = patched
        stack.enter_context(mock.patch.object(mapper_scan, 'fetch_profile_counts', side_effect=profiles))
        saved = {}
        stack.enter_context(mock.patch.object(mapper_scan, 'save_state', side_effect=saved.update))
        for name in ['save_cache', 'clear_state']:
            stack.enter_context(mock.patch.object(mapper_scan, name))
        stack.enter_context(mock.patch.object(
            scan_logic, 'resolve_users_parallel',
            side_effect=lambda ids, *a, **k: {i: names[i] for i in ids if i in (names or {})}))
        mapper_scan.run_mapper_scan()
        stack.close()
        board, _, _, years, _ = published.call_args.args
        self.board = {m['osu_id']: m for m in board['mappers']}
        return years['years']['2026'], asked, saved

    def test_hidden_set_is_remembered_and_counted_once_on_every_board(self):
        cache = mapper_scan.new_cache()
        hidden = bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1), ('osu', 7, 8)])
        first, _, _ = self.run_scan(cache, [hidden])
        plays = {uid: m['playcount'] for uid, m in self.board.items()}
        again, asked, _ = self.run_scan(cache, [])
        self.assertEqual(first['total_sets'], 3)
        self.assertEqual(again['total_sets'], 3, 'the run that did not re-read the profile keeps it')
        self.assertEqual(again['ranked'][0]['by_mode'], {'osu': 2, 'taiko': 1})
        self.assertEqual({r['osu_id'] for r in again['gds']}, {2, 3, 7, 8}, 'collaborators are credited')
        self.assertEqual({uid: m['playcount'] for uid, m in self.board.items()}, plays,
                         'plays must not come and go with the profile rotation')
        self.assertNotIn(1, asked, 'nothing is missing any more, so the profile is not read again')

    def test_profile_with_more_sets_than_the_crawl_found_is_read_again(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [])
        _, asked, _ = self.run_scan(cache, [])
        self.assertIn(1, asked)

    def test_retry_after_a_failed_publish_does_not_count_twice(self):
        cache = mapper_scan.new_cache()
        hidden = bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1), ('osu', 7)])
        _, _, state = self.run_scan(cache, [hidden], publish=False)
        plays = self.board[1]['playcount'], self.board[7]['playcount']
        retried, _, _ = self.run_scan(cache, [], state=state)
        self.assertEqual(retried['total_sets'], 3)
        self.assertEqual((self.board[1]['playcount'], self.board[7]['playcount']), plays)

    def test_hidden_set_that_search_lists_again_counts_once(self):
        cache = mapper_scan.new_cache()
        cache['hidden_sets'][2] = sets()[1]
        again, _, _ = self.run_scan(cache, [])
        self.assertEqual(again['total_sets'], 2)
        self.assertEqual(cache['hidden_sets'], {})

    def test_set_gone_from_a_profile_read_in_full_is_forgotten(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1)])])
        short, _, _ = self.run_scan(cache, [], due=True)
        self.assertEqual(short['total_sets'], 3, 'a listing that was cut short proves nothing')
        whole = {**self.ROW, 'profile_ranked_by_mode': {'osu': 2}, 'profile_loved_by_mode': {'osu': 1}}
        gone, _, _ = self.run_scan(cache, [], due=True, row=whole)
        self.assertEqual(gone['total_sets'], 2)

    def test_people_known_only_from_hidden_sets_get_their_current_name(self):
        cache = mapper_scan.new_cache()
        names = {5: 'Renamed', 7: 'Guest'}
        self.run_scan(cache, [bset(10, 5, '2026-07-01T00:00:00Z', [('osu', 5), ('osu', 7)])], names=names)
        again, asked, _ = self.run_scan(cache, [], names=names)
        self.assertEqual({r['osu_id']: r['username'] for r in again['ranked'] + again['gds']
                          if r['osu_id'] in names}, names)
        self.assertIn(5, asked, 'a host with nothing else on the ladder is still re-read')

    def test_guests_known_only_from_hidden_sets_get_their_profile_read(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1), ('osu', 7)])])
        _, asked, _ = self.run_scan(cache, [])
        self.assertIn(7, asked)

    def test_account_osu_hides_is_marked_and_not_asked_for_every_run(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [], restricted={1})
        self.assertTrue(self.board[1]['no_profile'])
        self.assertNotIn('no_profile', self.board[2])
        _, asked, _ = self.run_scan(cache, [], restricted={1})
        self.assertNotIn(1, asked)
        self.assertTrue(self.board[1]['no_profile'])
        _, asked, _ = self.run_scan(cache, [], due=True)
        self.assertIn(1, asked, 'an account can come back')
        self.assertNotIn('no_profile', self.board[1])

    def test_authors_read_without_the_owners_endpoint_are_not_remembered(self):
        cache = mapper_scan.new_cache()
        self.run_scan(cache, [bset(9, 1, '2026-07-01T00:00:00Z', [('osu', 1)])], mode='none')
        self.assertEqual(cache['hidden_sets'], {})


class NominationTests(unittest.TestCase):
    names = {10: 'One'}

    def scan(self, modes, nominated, pages=None, index=None, load=None):
        pages = pages or {}
        bns = [{'osu_id': 10, 'username': 'One', 'modes': modes, 'is_current': True}]
        stored = {}

        def save(data, path='leaderboard'):
            stored[path] = data
            return True

        with mock.patch.object(scan_logic, 'get_token', return_value='token'), \
                mock.patch.object(global_scan.bn_data, 'get_all_bns', return_value=bns), \
                mock.patch.object(global_scan, 'load_from_firebase',
                                  side_effect=load or (lambda path='leaderboard', strict=False: index if path == 'nomination_index' else {})), \
                mock.patch.object(global_scan, 'fetch_bn_nominations',
                                  side_effect=nominated if callable(nominated) else lambda *a, **k: nominated), \
                mock.patch.object(global_scan, 'deep_fetch_set', side_effect=lambda sid, t: pages.get(sid)) as read, \
                mock.patch.object(scan_logic, 'resolve_users_parallel',
                                  side_effect=lambda ids, *a, **k: {i: self.names.get(i, f'User_{i}') for i in ids}), \
                mock.patch.object(global_scan, 'save_to_firebase', side_effect=save), \
                mock.patch.object(global_scan.time, 'sleep'):
            global_scan.run_global_scan()
        self.read, self.stored = [c.args[0] for c in read.call_args_list], stored
        return stored.get('bn_years', {}).get('years')

    def test_nominations_follow_the_year_the_set_ranked(self):
        years = self.scan([], sets())
        self.assertEqual({y: s['noms'] for y, s in years.items() if s['noms']}, {
            '2025': [{'osu_id': 10, 'username': 'One', 'by_mode': {'osu': 1}}],
            '2026': [{'osu_id': 10, 'username': 'One', 'by_mode': {'osu': 1, 'taiko': 1, 'mania': 1}}],
        })
        self.assertTrue(all(s['last_scan'] for s in years.values()), 'an empty year is still stamped')

    def test_nominator_who_changed_mode_keeps_old_sets_in_a_mode_they_have(self):
        years = self.scan(['taiko'], [bset(1, 1, '2018-01-01T00:00:00Z', [('osu', 1)])])
        self.assertEqual(years['2018']['noms'][0]['by_mode'], {'osu': 1})

    def test_nominators_no_list_can_show_are_read_off_the_set_pages(self):
        listings = {10: [bset(1, 1, '2012-01-01T00:00:00Z', [('osu', 1)]), bset(2, 1, '2013-01-01T00:00:00Z', [('osu', 1)]),
                         bset(3, 1, '2007-11-01T00:00:00Z', [('osu', 1)])],
                    20: [bset(1, 1, '2012-01-01T00:00:00Z', [('osu', 1)]), bset(4, 1, '2012-02-01T00:00:00Z', [('osu', 1)])]}
        listed = lambda uid, *a, **k: listings.get(uid)       # 30 is restricted: no listing at all
        page = lambda other, name: {'current_nominations': [{'user_id': 10}, {'user_id': other}],
                                    'related_users': [{'id': 10, 'username': 'One'}, {'id': other, 'username': name}]}
        self.scan([], listed, {1: page(20, 'Unlisted'), 2: page(30, 'Hidden')})
        self.assertEqual({b['username'] if b['osu_id'] == 30 else b['osu_id']: b['total'] for b in self.stored['leaderboard']['top_bns']},
                         {10: 3, 20: 2, 'Hidden': 1})
        self.assertEqual(sorted(self.read), [1, 2], '2007 sets had one nominator')
        self.assertEqual(self.stored['nomination_index']['sets']['2'], [10, 30])
        self.assertEqual({(d['bn1_id'], d['bn2_id']) for d in self.stored['leaderboard']['duos']}, {(10, 20), (10, 30)})
        first = self.stored
        self.scan([], listed, index=first['nomination_index'])
        self.assertEqual(self.read, [], 'a page is read once')
        self.assertEqual([b['total'] for b in self.stored['leaderboard']['top_bns']],
                         [b['total'] for b in first['leaderboard']['top_bns']])

    def test_unreadable_index_stops_the_scan_instead_of_losing_the_pages(self):
        def fails(*paths):
            def load(path='leaderboard', strict=False):
                if path in paths and strict:
                    raise OSError('down')
            return load

        for down in (('nomination_index',), ('leaderboard',), ('leaderboard', 'nomination_index')):
            self.scan([], sets(), load=fails(*down))
            self.assertEqual(self.stored, {}, down)
        self.scan([], sets(), load=fails())
        self.assertIn('leaderboard', self.stored, 'nothing published yet is not a failure')

    def test_a_page_that_names_nobody_is_read_once(self):
        lone = [bset(1, 1, '2012-01-01T00:00:00Z', [('osu', 1)])]
        self.scan([], lone, {1: {'current_nominations': []}})
        self.assertEqual(self.read, [1])
        self.scan([], lone, index=self.stored['nomination_index'])
        self.assertEqual(self.read, [])

    def test_failed_reads_are_told_from_absent_ones_when_asked(self):
        with mock.patch.object(global_scan, 'FIREBASE_URL', 'https://example.invalid'), \
                mock.patch.object(global_scan.requests, 'get', side_effect=OSError('down')):
            self.assertIsNone(global_scan.load_from_firebase('x'))
            with self.assertRaises(OSError):
                global_scan.load_from_firebase('x', strict=True)

    def test_nominators_carry_the_name_they_use_now(self):
        with mock.patch.dict(self.names, {10: 'Renamed'}):
            self.scan([], sets())
        self.assertEqual(self.stored['leaderboard']['top_bns'][0]['username'], 'Renamed')

    def test_hidden_account_has_no_listing_rather_than_an_empty_one(self):
        with mock.patch.object(global_scan, 'safe_api_get', return_value=None):
            self.assertIsNone(global_scan.fetch_bn_nominations(10, 'token'))

    def test_set_repeated_across_pages_counts_once(self):
        pages = [[{'id': i} for i in range(100)], [{'id': i} for i in range(99, 150)]]
        answers = [mock.Mock(json=mock.Mock(return_value=p)) for p in pages]
        with mock.patch.object(global_scan, 'safe_api_get', side_effect=answers), \
                mock.patch.object(global_scan.time, 'sleep'):
            self.assertEqual(len(global_scan.fetch_bn_nominations(10, 'token')), 150)


class PublishYearsTests(unittest.TestCase):
    def test_years_land_before_the_board_and_a_failure_keeps_the_old_board(self):
        for module, publish, path, board in [
                (mapper_scan, lambda: mapper_scan.publish_mapper_results({}, None, None, {}), 'mapper_years', 'mappers'),
                (global_scan, lambda: global_scan.publish_scan_results({}, {}, {}), 'bn_years', 'leaderboard')]:
            for lands in (True, False):
                order = []

                def save(data, path='leaderboard'):
                    order.append(path)
                    return lands or not path.endswith('_years')

                with self.subTest(path=path, lands=lands), \
                        mock.patch.object(module, 'save_to_firebase', side_effect=save):
                    self.assertEqual(publish(), lands)
                    self.assertEqual([p for p in order if p != 'nomination_index'],
                                     [path, board] if lands else [path])


class YearEndpointTests(unittest.TestCase):
    def setUp(self):
        web_app.GZIP_CACHE.clear()
        self.addCleanup(web_app.GZIP_CACHE.clear)
        self.client = web_app.app.test_client()
        self.store = {}
        patch = mock.patch.object(web_app, 'get_leaderboard_data', side_effect=self.store.get)
        self.load = patch.start()
        self.addCleanup(patch.stop)

    def land(self, scan, year, **data):
        self.store[web_app.next_path(f'{scan}/years/{year}')] = data

    def test_merges_both_scans_and_notices_when_either_lands(self):
        self.land('mapper_years', 2026, last_scan='b', total_sets=3, ranked=[{'osu_id': 1}], gds=[{'osu_id': 2}])
        half = self.client.get('/api/year/2026')
        self.assertEqual(half.get_json()['noms'], [])
        self.assertEqual(half.headers['Cache-Control'], 'no-store', 'a missing half is a failed read')
        self.land('bn_years', 2026, last_scan='a', noms=[{'osu_id': 3}])
        whole = self.client.get('/api/year/2026')
        self.assertIn('max-age', whole.headers['Cache-Control'])
        self.assertEqual(whole.get_json(), {
            'last_scan': ['b', 'a'], 'total_sets': 3,
            'ranked': [{'osu_id': 1}], 'gds': [{'osu_id': 2}], 'noms': [{'osu_id': 3}]})
        self.land('mapper_years', 2026, last_scan='c', total_sets=4)
        self.assertEqual(self.client.get('/api/year/2026').get_json()['total_sets'], 4)

    def test_retried_publish_of_the_same_scan_is_noticed(self):
        for published, total in (('x', 1), ('y', 2)):
            self.land('mapper_years', 2026, last_scan='a', published=published, total_sets=total)
            self.assertEqual(self.client.get('/api/year/2026').get_json()['total_sets'], total)

    def test_boards_firebase_dropped_for_being_empty_come_back_empty(self):
        self.land('bn_years', 2026, last_scan='a', noms=[{'osu_id': 3}])
        self.assertEqual(self.client.get('/api/year/2026').get_json(), {
            'last_scan': [None, 'a'], 'total_sets': 0, 'ranked': [], 'gds': [], 'noms': [{'osu_id': 3}]})

    def test_years_of_the_same_scan_are_not_mixed_up(self):
        for year, total in ((2025, 1), (2026, 3)):
            self.land('mapper_years', year, last_scan='a', total_sets=total)
        self.assertEqual([self.client.get(f'/api/year/{y}').get_json()['total_sets'] for y in (2025, 2026)], [1, 3])

    def test_page_opens(self):
        self.assertEqual(self.client.get('/years').status_code, 200)

    def test_empty_year_is_not_kept_by_browsers(self):
        r = self.client.get('/api/year/2026')
        self.assertIsNone(r.get_json())
        self.assertEqual(r.headers['Cache-Control'], 'no-store')

    def test_serves_the_first_year_to_the_current_one(self):
        with mock.patch.object(web_app, 'datetime') as clock:
            clock.now.return_value.year = 2030
            codes = [self.client.get(f'/api/year/{y}').status_code for y in (2006, 2007, 2030, 2031)]
        self.assertEqual(codes, [404, 200, 200, 404])


class FirebaseHiccupTests(unittest.TestCase):
    def test_a_failed_read_keeps_the_last_good_copy_and_is_not_hammered(self):
        with mock.patch.dict(web_app.LEADERBOARD_CACHE, clear=True), \
                mock.patch.object(web_app.time, 'time') as clock, \
                mock.patch.object(global_scan, 'load_from_firebase', side_effect=['good', None, 'new']) as load:
            seen = []
            for now in (0, 299, 301, 302, 332):
                clock.return_value = now
                seen.append(web_app.get_leaderboard_data('x'))
        self.assertEqual(seen, ['good', 'good', 'good', 'good', 'new'])
        self.assertEqual(load.call_count, 3)


    def test_a_failed_read_does_not_replace_one_that_landed_meanwhile(self):
        def slow(path):
            web_app.LEADERBOARD_CACHE[path] = {'data': 'good', 'expires_at': 0}

        with mock.patch.dict(web_app.LEADERBOARD_CACHE, clear=True), \
                mock.patch.object(global_scan, 'load_from_firebase', side_effect=slow):
            self.assertEqual(web_app.get_leaderboard_data('x'), 'good')

    def test_a_scan_that_came_back_short_is_not_kept(self):
        for unread, kept in ((0, True), (2, False)):
            result = {'username': 'A', 'leaderboard': [], 'unread_sets': unread, 'listing_truncated': False}
            with mock.patch.dict(web_app.SCAN_CACHE, clear=True), \
                    mock.patch.object(scan_logic, 'generate_bn_leaderboard_for_user', return_value=result):
                web_app.run_scan_job('job', 'a', 'bn', mock.Mock(is_set=lambda: False))
                self.assertEqual('a:bn' in web_app.SCAN_CACHE, kept)


if __name__ == '__main__':
    unittest.main()
