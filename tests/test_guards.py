"""Each guard of the update on its own. Most mistakes would also heal later by another way, which
is why the month in test_month.py does not notice when one of these is gone."""
import json
import os
import random
import tempfile
import time
import unittest
from unittest import mock

import truth
from helpers import Site, reveal, small
from osuscan import guild, state, store
from osuscan.osu import Osu, Unreadable
from osuscan.rules import Map, nomination_modes, record
from osuscan.update import GiveUp, Update

ANSWER = {'id': 5, 'user_id': 1, 'status': 'ranked', 'creator': 'x', 'beatmaps': [
    {'id': 9, 'mode': 'osu', 'user_id': 1, 'last_updated': '2020', 'status': 'ranked', 'playcount': 3}]}


class RecordTests(unittest.TestCase):
    known = {'maps': [Map(9, 'osu', 'ranked', 1, 1, '2020', [1, 2])], 'noms': {7: 'osu', 8: 'osu'}, 'noms_sure': True}

    def test_co_authors_are_kept_only_while_the_difficulty_is_the_same(self):
        self.assertEqual(record(ANSWER, self.known)['maps'][0].owners, [1, 2])
        for change in ({'user_id': 3}, {'last_updated': '2021'}):
            changed = {**ANSWER, 'beatmaps': [{**ANSWER['beatmaps'][0], **change}]}
            self.assertIsNone(record(changed, self.known)['maps'][0].owners)

    def test_a_ranked_page_that_names_no_nominator_erases_none(self):
        self.assertEqual(record({**ANSWER, 'current_nominations': []}, self.known)['noms'], {7: 'osu', 8: 'osu'})
        reset = record({**ANSWER, 'status': 'qualified', 'current_nominations': []}, self.known)
        self.assertEqual(reset['noms'], {})

    def test_remembers_how_many_nominators_osu_counts(self):
        self.assertEqual(record({**ANSWER, 'nominations_summary': {'current': 3}})['noms_least'], 3)
        named = {**ANSWER, 'nominations_summary': {'current': 3}, 'current_nominations': [{'user_id': 7}]}
        self.assertNotIn('noms_least', record(named))

    def test_a_nomination_in_two_modes_counts_under_the_main_one_of_the_set(self):
        bset = {'maps': [], 'modes': ['taiko'], 'noms': {7: 'osu,taiko'}}
        self.assertEqual(nomination_modes(bset, 7, []), ['taiko', 'osu'])


class StateFileTests(unittest.TestCase):
    def test_a_crash_while_saving_keeps_the_last_good_state(self):
        with tempfile.TemporaryDirectory() as folder, \
                mock.patch.dict(os.environ, STATE_FILE=os.path.join(folder, 'state.json.gz')):
            good = state.new()
            state.save(good)
            with mock.patch.object(state.os, 'replace', side_effect=KeyboardInterrupt), \
                    self.assertRaises(KeyboardInterrupt):
                state.save({**good, 'complete': True})
            self.assertEqual(state.load(), good)

    def test_a_damaged_file_is_no_state(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'state.json.gz')
            with mock.patch.dict(os.environ, STATE_FILE=path):
                state.save(state.new())
                with open(path, 'rb') as f:
                    whole = f.read()
                for damaged in (b'', b'nonsense', whole[:-20], whole[:20] + bytes(20) + whole[40:]):
                    with open(path, 'wb') as f:
                        f.write(damaged)
                    with mock.patch('builtins.print'):
                        self.assertIsNone(state.load())


class DueTests(unittest.TestCase):
    def due(self, ages, since, days=10, **more):
        """How many of the things read `ages` days ago are due, `since` days after the last update."""
        with mock.patch.object(time, 'time', lambda: 1_800_000_000):
            work = Update({**state.new(), 'updated': 1_800_000_000 - int(since * 86400) if since else 0}, None)
            return len(work.due(range(len(ages)), lambda i: ages[i] and work.now - ages[i] * 86400, days, **more))

    def test_reads_its_share_since_the_last_update(self):
        self.assertEqual(self.due([5] * 1000, since=1), 100)
        self.assertEqual(self.due([5] * 1000, since=3), 300)

    def test_reads_everything_that_was_never_read_or_is_late(self):
        self.assertEqual(self.due([None] * 20 + [11] * 30 + [5] * 50, since=.01), 50)

    def test_a_first_update_does_not_read_again_what_the_old_data_knew(self):
        self.assertEqual(self.due([2] * 1000 + [None] * 5, since=None), 5)


class UpdateTests(unittest.TestCase):
    def setUp(self):
        self.world = small()
        reveal(self.world)
        self.site = Site(self.world)

    def wrong(self):
        return truth.differences(truth.figures(truth.boards(self.world)),
                                 truth.figures_of_files(self.site.files()), skip=('subs',))

    def test_a_broken_page_costs_no_flood_of_requests(self):
        self.world.sleep(8 * 86400)
        work = self.site.update(fail=lambda q: 'partial' if q.kind == 'search' else None)
        self.assertLess(work.osu.requests['mapsets'], 15)

    def test_nonsense_from_mappers_guild_stops_no_update(self):
        someone = {'osuId': 5, 'username': 'x', 'modesInfo': [], 'history': []}
        for answer in (None, [someone], {'users': None}, {'users': ['x']}, {'users': [someone, {**someone, 'osuId': None}]},
                       {'users': [{**someone, 'history': ['osu']}]}):
            before = self.site.state()['nominators']
            self.world.sleep(86400)
            with mock.patch.object(self.world, '_guild', lambda *_: (200, json.dumps(answer).encode())):
                self.site.update()
            self.assertIn('its list stays as it was', self.site.log)
            self.assertEqual(self.site.state()['nominators'], before)

    def test_every_page_is_read_once_a_day_right_after_midnight(self):
        pages = [[str(n), ['', n], 1_800_000_000] for n in range(1240)]
        work, asked = Update({**state.new(), 'pages': pages}, mock.Mock(answers=0)), []

        def read(page, *_):
            asked.append(page)
            page[2] = work.now
        with mock.patch.object(work, 'read_page', read):
            for hour in range(48):
                work.now = 1_800_057_600 + 300 + hour * 3600        # midnight, 16 January 2027
                before = len(asked)
                work.read_pages()
                self.assertEqual(len(asked) - before, 1 if hour % 24 else 1240, hour)

    def test_a_dead_search_leaves_time_for_the_other_reads(self):
        pages = [[str(n), ['', n], 1_800_000_000, 0] for n in range(1240)]
        pages[7][2] = 1_700_000_000         # broken for long: it must not come first
        work, asked = Update({**state.new(), 'pages': pages}, mock.Mock(answers=0)), []
        work.now = 1_800_057_900

        def read(page, *_):
            asked.append(page)
            raise Unreadable('down')
        with mock.patch.object(work, 'read_page', read):
            work.read_pages()
        self.assertEqual(len(asked), 5)
        self.assertNotIn(pages[7], asked)

    def test_a_map_that_ranks_between_two_profile_reads_is_not_a_difference_for_days(self):
        host = max((u for u in self.world.users.values() if u.visible), key=lambda u: u.subs).id
        ranked = []

        def rank(request):      # after the events were read, before the profile is
            if request.kind == 'user' and not ranked:
                ranked.append(self.world.new_set(host, [('osu', [host])], 'qualified'))
        self.world.sleep(3 * 86400)
        self.site.update(fail=rank)
        self.assertTrue(ranked)
        self.world.sleep(3600)
        self.site.update()
        self.assertFalse(any(self.site.state()['people'][host]['extra'].values()))
        self.assertEqual(self.wrong(), [])

    def test_a_few_pages_broken_for_good_do_not_stop_the_updates(self):
        broken = [s.id for s in self.world.sets.values() if s.status == 'ranked'][:6]
        kept = self.site.state()
        kept['check'] = broken
        self.site.saved = state.dump(kept)
        for _ in range(3):
            self.world.sleep(3 * 86400)
            self.site.update(fail=lambda q: 500 if q.kind == 'set' else None)
        now = self.site.state()['updated']
        self.assertLess(max(now - p[2] for p in self.site.state()['pages']), 7 * 86400)
        self.assertLess(max(now - p['read'] for p in self.site.state()['people'].values()), 30 * 86400)
        self.assertEqual(now, self.site.state()['done']['everything'])

    def test_many_maps_taken_down_from_one_page_do_not_freeze_it(self):
        first = sorted((s['ranked'], sid) for sid, s in self.site.state()['sets'].items() if s['ranked'])[:25]
        for _, sid in first:
            self.world.take_down(sid)
        self.site.wait(10 * 24, every=24)
        now = self.site.state()
        self.assertLess(now['updated'] - now['pages'][0][2], 7 * 86400)
        self.assertLessEqual({sid for _, sid in first}, now['sets'].keys(), 'taken down still counts')

    def test_a_search_broken_for_long_is_never_believed(self):
        self.world.sleep(8 * 86400)
        for _ in range(3):
            work = self.site.update(1, fail=lambda q: 'partial' if q.kind == 'search' else None)
            self.assertLess(work.osu.requests['mapsets'], 25)
        self.assertLess(sum('hidden' in s for s in self.site.state()['sets'].values()), 10)

    def test_a_dead_search_is_not_a_good_update_and_costs_little(self):
        before = self.site.state()['done']['everything']
        self.world.sleep(8 * 86400)
        work = self.site.update(fail=lambda q: 500 if q.kind == 'search' else None)
        self.assertEqual(self.site.state()['done']['everything'], before)
        self.assertLess(work.osu.seconds['map pages'] + work.osu.requests['map pages'], 80)

    def test_a_broken_page_is_asked_for_once_a_run(self):
        kept = self.site.state()
        kept['check'] = [s.id for s in self.world.sets.values() if s.status == 'ranked'][:12]
        self.site.saved = state.dump(kept)
        work = self.site.update(1, fail=lambda q: 500 if q.kind == 'set' else None)
        self.assertLess(work.osu.requests['mapsets'], 5 * 5 + 7 * 2 + 10)

    def test_a_set_the_search_still_lists_after_it_lost_its_rank(self):
        bset = next(s for s in self.world.sets.values() if s.status == 'ranked')
        real = Osu.search

        def late(osu, *args):
            answer = real(osu, *args)
            for s in answer['beatmapsets']:
                if s['id'] == bset.id:
                    s.update(status='pending', ranked_date=None)
            return answer
        self.world.sleep(8 * 86400)
        with mock.patch.object(Osu, 'search', late):
            work = self.site.update()
        self.assertGreater(work.osu.requests['map pages'], 2)
        self.assertNotIn('Stopped early', self.site.log)

    def test_wrong_not_found_answers_heal_within_days(self):
        self.world.sleep(3 * 86400)
        self.site.update(fail=lambda q: 404 if q.kind == 'user' else None)
        self.assertTrue(any(p['gone'] for p in self.site.state()['people'].values()))
        self.site.wait(3 * 24, every=12)
        self.assertEqual(truth.differences(truth.figures(truth.boards(self.world)),
                                           truth.figures_of_files(self.site.files())), [])

    def test_what_failed_runs_did_not_read_is_read_by_the_next_good_one(self):
        for _ in range(10):
            self.site.update(23, fail=lambda q: 500 if q.kind == 'search' else None)
        self.site.update(1)
        now = self.site.state()['updated']
        self.assertLess(max(now - page[2] for page in self.site.state()['pages']), 7 * 86400)

    def test_a_long_list_of_events_is_read_to_where_we_were(self):
        users = [u.id for u in self.world.users.values() if u.visible]
        ranked = [s for s in self.world.sets.values() if s.status == 'ranked'][:70]
        for bset in ranked:
            self.world.change_owners(bset.maps[0].id, [bset.host] if self.world.users[bset.host].visible and
                                     bset.maps[0].owners != [bset.host] else [users[0], users[1]])
        self.world.sleep(3600)
        self.site.update()
        self.assertEqual(self.wrong(), [])

    def test_a_difference_that_could_not_be_looked_into_is_looked_into_next_time(self):
        host = max((u for u in self.world.users.values() if u.visible), key=lambda u: u.subs).id
        # The search does not have it and its event is lost: only the profile tells.
        sid = self.world.new_set(host, [('osu', [host])], 'ranked')
        self.world.take_down(sid)
        self.world.sleep(3 * 86400)
        self.site.update(fail=lambda q: 500 if q.kind in ('events', 'set', 'listing') else None)
        self.site.update(1, fail=lambda q: 500 if q.kind == 'events' else None)
        self.assertIn(sid, self.site.state()['sets'])
        self.assertFalse(any(self.site.state()['people'][host]['extra'].values()))

    def test_a_difference_a_cut_run_never_looked_into_is_looked_into_next_time(self):
        host = max((u for u in self.world.users.values() if u.visible), key=lambda u: u.subs).id
        sid = self.world.new_set(host, [('osu', [host])], 'ranked')
        self.world.take_down(sid)
        self.world.sleep(3 * 86400)
        no_events = lambda q: 500 if q.kind == 'events' else None
        with mock.patch.object(Update, 'look_into_differences', side_effect=GiveUp('the time is up')):
            self.site.update(fail=no_events)
        self.site.update(1, fail=no_events)
        self.assertIn(sid, self.site.state()['sets'])

    def test_a_map_found_just_before_the_run_is_cut_is_not_counted_twice(self):
        host = max((u for u in self.world.users.values() if u.visible), key=lambda u: u.subs).id
        sid = self.world.new_set(host, [('osu', [host])], 'ranked')
        self.world.take_down(sid)
        self.world.sleep(3 * 86400)
        real = Update.check

        def cut(work):
            real(work)
            if work.explained:
                raise GiveUp('the time is up')
        with mock.patch.object(Update, 'check', cut):
            self.site.update(fail=lambda q: 500 if q.kind == 'events' else None)
        self.assertIn(sid, self.site.state()['sets'])
        self.assertFalse(any(self.site.state()['people'][host]['extra'].values()))

    def test_a_mapset_with_more_than_two_nominators_is_not_done_with_two(self):
        bset = next(s for s in self.world.sets.values() if s.status == 'ranked' and len(s.noms) > 2)
        kept = self.site.state()
        known = kept['sets'][bset.id]
        known.update(noms=dict(list(known['noms'].items())[:2]), noms_sure=False, noms_least=len(bset.noms))
        self.site.saved = state.dump(kept)
        with mock.patch('osuscan.update.MIXED_PER_RUN', 0):
            self.site.update(1)
        self.assertEqual(set(self.site.state()['sets'][bset.id]['noms']), {uid for uid, _ in bset.noms})

    def test_one_nominator_whose_list_is_broken_does_not_stop_the_search_for_the_others(self):
        bset = next(s for s in self.world.sets.values() if s.status == 'ranked' and len(s.noms) == 2)
        kept = self.site.state()
        known = kept['sets'][bset.id]
        known.update(noms=dict(list(known['noms'].items())[:1]), noms_sure=False)
        broken = next(uid for uid in kept['nominators'] if uid not in known['noms'])
        kept['people'][broken]['listed'] = 0
        self.site.saved = state.dump(kept)
        self.site.update(1, fail=lambda q: 500 if q.kind == 'listing' else None)
        self.assertEqual(set(self.site.state()['sets'][bset.id]['noms']), {uid for uid, _ in bset.noms})

    def test_a_nominator_without_modes_on_the_guild_keeps_the_ones_we_know(self):
        work = Update({**state.new(), 'people': {7: {**state.person('x'), 'modes': ['taiko']}}}, None)
        with mock.patch.object(guild, 'nominators', lambda: [(7, 'x', [])]):
            work.read_guild()
        self.assertEqual(work.people[7]['modes'], ['taiko'])

    def test_a_missed_qualified_map_is_found_within_a_day(self):
        sid = self.world.new_set(status='qualified')
        no_events = lambda q: 500 if q.kind in ('events', 'user', 'listing') else None
        self.site.update(1, fail=no_events)
        self.assertNotIn(sid, self.site.state()['sets'])
        self.world.sleep(24 * 3600)
        self.site.update(fail=no_events)
        self.assertIn(sid, self.site.state()['sets'])

    def test_what_is_still_to_be_looked_at_outlives_the_run(self):
        bset = next(s for s in self.world.sets.values() if s.status == 'ranked')
        self.world.disqualify(bset.id)
        self.site.update(1, fail=lambda q: 500 if q.kind == 'set' else None)
        self.assertIn(bset.id, self.site.state()['check'])
        self.site.update(1)
        self.assertEqual(self.site.state()['check'], [])


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.world = small()
        self.firebase = store.Firebase(self.world.firebase.url, self.world.firebase.secret, 'dev')

    def test_a_reader_of_the_last_manifest_still_finds_its_files(self):
        with self.world.installed():
            store.publish(self.firebase, {'a': [1]}, {}, None)
            before = store.read_manifest(self.firebase)
            store.publish(self.firebase, {'a': [2]}, {}, before)
            self.assertTrue(store.read_file(self.firebase, 'a', before['files']['a']))
            store.publish(self.firebase, {'a': [3]}, {}, store.read_manifest(self.firebase))
            with self.assertRaises(store.StoreError):
                store.read_file(self.firebase, 'a', before['files']['a'])

    def test_a_file_that_goes_back_to_its_old_content_is_kept(self):
        with self.world.installed():
            for content in ([1], [2], [1], [1], [2]):
                store.publish(self.firebase, {'a': content}, {}, store.read_manifest(self.firebase))
                now = store.read_manifest(self.firebase)
                self.assertTrue(store.read_file(self.firebase, 'a', now['files']['a']))

    def test_a_large_publish_is_accepted(self):
        with self.world.installed():
            store.publish(self.firebase, {'a': [random.Random(1).randbytes(1_500_000).hex()]}, {}, None)
            self.assertTrue(store.read_manifest(self.firebase)['files']['a'])

    def test_a_damaged_file_is_refused(self):
        with self.world.installed():
            store.publish(self.firebase, {'a': [1]}, {}, None)
            version = store.read_manifest(self.firebase)['files']['a']
            self.world.firebase.update({f'dev/v2/files/a/{version}': store.split(store.pack([2])[1])})
            with self.assertRaises(store.StoreError):
                store.read_file(self.firebase, 'a', version)

    def test_a_large_file_is_cut_into_texts_firebase_accepts(self):
        with self.world.installed(), mock.patch.object(store, 'CHUNK', 10):
            store.publish(self.firebase, {'a': list(range(500))}, {}, None)
            version = store.read_manifest(self.firebase)['files']['a']
            self.assertGreater(len(self.world.firebase.get(f'dev/v2/files/a/{version}')), 5)
            self.assertEqual(store.pack(store.read_file(self.firebase, 'a', version))[0], version)

    def test_nonsense_totals(self):
        fine = {'mapsets': 62000, 'plays': 26_000_000_000}
        self.assertEqual(store.nonsense(fine, {'mapsets': 62020, 'plays': 26_030_000_000}, 1), [])
        self.assertEqual(store.nonsense(fine, {'mapsets': 62300, 'plays': 26_600_000_000}, 24 * 14), [])
        for wrong in ({**fine, 'mapsets': 61000}, {**fine, 'mapsets': 0}, {'mapsets': 62000}, {**fine, 'plays': 52_000_000_000}):
            self.assertEqual(len(store.nonsense(fine, wrong, 1)), 1, wrong)


if __name__ == '__main__':
    unittest.main()
