"""One test for each mistake the scans before this version made, so that none comes back.

The ones of the website itself are in test_app.py.
"""
import unittest
import unittest.mock
from collections import Counter

import fake_osu
import truth
from helpers import Site, reveal, small
from osuscan.osu import NotFound, Osu, Unreadable
from osuscan.rules import Map
from osuscan import boards, state
from osuscan.update import Update


class Case(unittest.TestCase):
    def setUp(self):
        self.world = small()
        reveal(self.world)

    def figures(self, site):
        return truth.figures_of_files(site.files())

    def assert_true(self, site):
        wrong = truth.differences(truth.figures(truth.boards(self.world)), self.figures(site),
                                  skip=('subs',))     # those may be two days old
        self.assertEqual([str(w)[:300] for w in wrong], [])

    def osu(self):
        return Osu(1000, 60)


class FailedReads(Case):
    """An error is not an answer: it never becomes "none" or "gone"."""

    def test_failed_listings_never_empty_a_split_by_mode(self):
        site = Site(self.world)
        host = max((u for u in self.world.users.values() if u.visible), key=lambda u: len(self.world.hosted[u.id])).id
        self.world.take_down(self.world.new_set(host, status='ranked'))     # only a list can tell which
        self.world.sleep(3 * 86400)
        asked = []

        def fault(request):
            if request.kind == 'listing':
                asked.append(request)
            return 500 if request.kind in ('listing', 'events') else None
        site.update(fail=fault)
        self.assertTrue(asked)
        before = self.figures(site)['profiles'][host]['rankedSets']
        self.assertEqual(sum(before[1].values()), before[0])
        self.assertGreater(before[0], 1)

    def test_a_counter_missing_from_a_profile_is_not_zero(self):
        site = Site(self.world)
        before = self.figures(site)
        real = Osu.profile

        def without_counters(osu, who, key='id'):
            answer = dict(real(osu, who, key))
            del answer['mapping_follower_count'], answer['ranked_beatmapset_count']
            return answer
        with unittest.mock.patch.object(Osu, 'profile', without_counters):
            site.wait(48, every=12)
        after = self.figures(site)
        self.assertEqual((after['subs'], after['profiles']), (before['subs'], before['profiles']))

    def test_osu_answering_not_found_to_everything_does_not_empty_the_boards(self):
        site = Site(self.world)
        before = len(site.state()['sets']), sum(p['subs'] for p in site.state()['people'].values())
        self.world.sleep(40 * 86400)            # everything is due again
        with unittest.mock.patch.multiple('osuscan.update', VANISHED_TOLERATED=3):
            site.update(fail=lambda q: 404 if q.kind in ('user', 'set', 'listing', 'users') else None)
        self.assertGreaterEqual(len(site.state()['sets']), before[0] - 3)
        self.assertLessEqual(sum(p['gone'] > 0 for p in site.state()['people'].values()), 3)

    def test_a_refused_key_publishes_nothing(self):
        site = Site(self.world, read=False)
        site.update(fail=lambda q: 401 if q.kind == 'token' else None)
        self.assertFalse(site.state()['complete'])

    def test_an_empty_first_page_of_the_search_erases_nothing(self):
        site = Site(self.world)
        before = self.figures(site)['mappers']
        self.world.sleep(10 * 86400)
        site.update(fail=lambda q: 'partial' if q.kind == 'search' else None)
        self.assertEqual(self.figures(site)['mappers'].keys(), before.keys())


class ShortReads(Case):
    def test_a_first_read_that_misses_maps_is_not_complete(self):
        site = Site(self.world, read=False)
        # The search says it is over after the second page, and reports no error.
        searches = []

        def short(request):
            if request.kind == 'search' and request.params.get('cursor_string') and 's' not in request.params:
                searches.append(request)
                return 'partial'
        site.update(fail=short)
        self.assertTrue(searches)
        self.assertIn('are missing here', site.log)
        self.assertFalse(site.state()['complete'], site.log)
        self.world.sleep(3600)      # no new plays, which may be a day old
        site.update()
        self.assertTrue(site.state()['complete'], site.log)
        self.assert_true(site)

    def test_one_percent_missing_is_too_much(self):
        work = Update({**state.new(), 'sets': {}}, None)
        for lists, complete in ((62_000, False), (100, True)):
            work.state['done'] = {}
            work.sets = {n: {'status': 'ranked'} for n in range(lists * 99 // 100)}
            work.osu = unittest.mock.Mock(total=lambda status, n=lists: n * (status == 'ranked'))
            with unittest.mock.patch('builtins.print'):
                work.compare_totals()
            self.assertEqual('totals' in work.state['done'], complete)

    def test_a_total_osu_does_not_give_stops_nothing(self):
        work = Update(state.new(), unittest.mock.Mock(total=lambda status: None))
        with unittest.mock.patch('builtins.print'):
            work.compare_totals()
        self.assertIn('totals', work.state['done'])

    def test_the_total_is_not_the_capped_one(self):
        # 2026-12-29: osu! said 13,478 while it had 62,392, and nothing would have noticed 48,000 missing maps.
        with unittest.mock.patch.object(fake_osu, 'TOTAL_CAP', 50), self.world.installed():
            ranked = sum(s.status in ('ranked', 'approved') and not s.taken for s in self.world.sets.values())
            self.assertGreater(ranked, 50)
            self.assertEqual(Osu(60, 10).total('ranked'), ranked)

    def test_a_list_that_moves_while_it_is_read_counts_each_map_once(self):
        host = self.world.new_set(status='ranked')
        host = self.world.sets[host].host
        for _ in range(105):
            self.world.sleep(60)
            self.world.new_set(host, status='ranked')
        self.world.sleep(60)
        expected = {s for s in self.world.hosted[host] if self.world.sets[s].status in ('ranked', 'approved', 'qualified')}
        for what in ('ranks', 'leaves'):
            moved = []

            def move(request):
                if request.kind == 'listing' and str(request.params.get('offset', 0)) != '0' and not moved:
                    if what == 'ranks':
                        moved.append(self.world.new_set(host, status='ranked'))
                    else:
                        moved.append(max(expected))
                        self.world.delete(moved[0])
            with self.world.installed():
                self.world.fail(move)
                found = self.osu().whole_listing(host, 'ranked')
                self.world.fail(None)
            self.assertTrue(moved)
            if what == 'ranks':     # listed on both pages, and one of them only
                self.assertEqual(found.keys() ^ expected, set())
                expected |= set(moved)
        # The one that slid over the edge is missing from the list, and still on the board.
        self.assertLess(len(found), len(expected))
        self.world.advance(1)
        site = Site(self.world)
        self.world.fail(None)
        self.assert_true(site)


class Nominations(Case):
    def test_a_short_nominator_list_is_completed_even_when_osu_counts_zero(self):
        """Old sets carry a counter of 0, which used to pass for "nobody is missing"."""
        old = min((s for s in self.world.sets.values() if s.status == 'ranked' and len(s.noms) == 2
                   and s.nom_count == 0 and self.world.users[s.noms[0][0]].visible), key=lambda s: s.ranked)
        with self.world.installed():
            answer = self.osu().mapset(old.id)
        self.assertEqual(answer['nominations_summary']['current'], 0)
        hidden = old.noms[0][0]
        self.world.restrict(hidden)
        site = Site(self.world)
        self.assertEqual(set(site.state()['sets'][old.id]['noms']), {uid for uid, _ in old.noms})

    def test_a_nominator_who_gets_restricted_keeps_the_nominations(self):
        site = Site(self.world)
        before = self.figures(site)['nominators']
        busiest = max(before, key=lambda uid: sum(before[uid][1].values()) if self.world.users[uid].visible else 0)
        self.world.restrict(busiest)
        site.wait(31 * 24, every=24)
        self.assertEqual(self.figures(site)['nominators'][busiest][1], before[busiest][1])

    def test_an_empty_nominated_list_is_checked_before_it_is_believed(self):
        site = Site(self.world)
        before = self.figures(site)['nominators']
        self.world.sleep(40 * 86400)
        real = Osu.whole_listing
        with unittest.mock.patch.object(Osu, 'whole_listing', lambda osu, uid, kind: (
                {} if kind == 'nominated' else real(osu, uid, kind))):
            site.update()
        self.assertEqual({uid: n[1] for uid, n in self.figures(site)['nominators'].items()},
                         {uid: n[1] for uid, n in before.items()})

    def test_two_who_nominated_a_set_of_several_modes_are_a_duo_of_it(self):
        """One works in osu! first, the other in taiko first. They shared this set all the same."""
        mapset = {'title': 't', 'artist': 'a', 'creator': 'h', 'host': 1, 'status': 'ranked', 'ranked': '2020-01-01T00:00:00Z',
                  'updated': '2020-01-01T00:00:00Z', 'nsfw': False, 'favs': 0, 'plays': 2, 'modes': ['osu', 'taiko'],
                  'noms': {2: '', 3: ''}, 'noms_sure': True,
                  'maps': [Map(1, 'osu', 'ranked', 1, 1, '', [1]), Map(2, 'taiko', 'ranked', 1, 1, '', [1])]}
        kept = state.new()
        kept['sets'][9], kept['updated'] = mapset, 1_800_000_000
        kept['people'] = {uid: state.person(str(uid)) for uid in (1, 2, 3)}
        kept['people'][2]['modes'], kept['people'][3]['modes'] = ['osu', 'taiko'], ['taiko', 'osu']
        files, _ = boards.build(kept)
        self.assertEqual(files['duos'][3], [1])


class Forgotten(Case):
    def test_a_taken_down_set_with_a_restricted_host_goes_once_it_loses_its_status(self):
        site = Site(self.world)
        bset = next(s for s in self.world.sets.values() if s.status == 'loved')
        self.world.take_down(bset.id)
        self.world.restrict(bset.host)
        site.wait(8 * 24, every=24)
        self.assertIn(bset.id, site.state()['sets'], 'taken down still counts')
        self.world.delete(bset.id)
        site.wait(31 * 24, every=24)
        self.assertTrue(site.state()['people'][bset.host]['gone'], 'no profile could tell')
        self.assertNotIn(bset.id, site.state()['sets'])

    def test_a_new_name_shows_within_a_week_everywhere(self):
        site = Site(self.world)
        renamed = next(u for u in self.world.users.values() if u.visible and u.subs == 0 and self.world.hosted[u.id])
        self.world.rename(renamed.id, 'A New Name')
        with unittest.mock.patch('osuscan.update.TOP_PROFILES', 5):    # else the profiles tell sooner
            site.wait(7 * 24, every=12)
        files = site.files()
        shard = files[boards.shard('people', renamed.id)]
        self.assertEqual(shard['names'][renamed.id], 'A New Name')
        self.assertEqual(files[boards.shard('ids', 'a new name')]['a new name'], renamed.id)
        self.assertEqual(self.figures(site)['names'].get(renamed.id, 'A New Name'), 'A New Name')

    def test_a_restricted_person_keeps_their_name(self):
        site = Site(self.world)
        before = self.figures(site)['names']
        uid = next(uid for uid in before if self.world.users[uid].visible)
        self.world.restrict(uid)
        site.wait(31 * 24, every=24)
        self.assertEqual(self.figures(site)['names'][uid], before[uid])
        self.assertTrue(site.state()['people'][uid]['gone'])

    def test_a_deleted_account_keeps_the_name_it_was_known_by(self):
        site = Site(self.world)
        uid = next(s.host for s in self.world.sets.values() if s.status == 'ranked' and self.world.users[s.host].visible)
        before = site.state()['people'][uid]['name']
        self.world.delete_user(uid)
        work = Update(site.state(), None)
        for name in (f'DeletedUser_{uid}', '[deleted user]'):       # what a map's page then calls them
            work.learn_name({'id': uid, 'username': name})
        self.assertEqual(work.people[uid]['name'], before)
        site.wait(31 * 24, every=24)
        self.assertEqual(self.figures(site)['names'][uid], before)

    def test_a_co_author_added_after_ranking_is_credited(self):
        site = Site(self.world)
        bset = next(s for s in self.world.sets.values() if s.status == 'ranked' and len(s.maps) == 1)
        other = next(u.id for u in self.world.users.values() if u.visible and u.id != bset.host)
        self.world.change_owners(bset.maps[0].id, [bset.host, other])
        self.world.sleep(3600)      # no new plays, which may be a day old
        site.update()
        self.assert_true(site)


if __name__ == '__main__':
    unittest.main()
