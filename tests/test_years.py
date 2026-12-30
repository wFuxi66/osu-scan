"""The plays and favourites a year added, which osu! does not give."""
import gzip
import json
import time
import unittest

from helpers import Site, small
from osuscan import boards, seed, state
from osuscan.rules import Map


def mapset(sid, host, ranked, plays, favs, makers=None, status='ranked'):
    return {'title': f't{sid}', 'artist': 'a', 'creator': '', 'host': host, 'status': status, 'ranked': f'{ranked}T00:00:00Z',
            'updated': '', 'favs': favs, 'plays': plays, 'noms': {}, 'noms_sure': True,
            'maps': [Map(sid * 10, 'osu', status, plays, host, '', makers or [host])]}


class YearTests(unittest.TestCase):
    def figures(self, kept, year, board):
        files, _ = boards.build(kept)
        return {uid: (modes[0], art[0]) for uid, _, modes, art in files[f'year/{year}'][board]}

    def test_a_year_gets_only_what_was_added_during_it(self):
        kept = {**state.new(), 'updated': 1_800_000_000}      # January 2027
        kept['people'] = {uid: state.person(f'n{uid}') for uid in (1, 2, 6)}
        kept['sets'] = {
            1: mapset(1, 1, '2018-05-01', 1000, 50),                    # old, still played, lost favourites
            2: mapset(2, 1, '2026-05-01', 300, 9, [1, 2]),              # new in 2026
            3: mapset(3, 2, '2018-05-01', 5000, 70),                    # old and not in the first list: unknown
            4: mapset(4, 2, '2027-01-02', 20, 3),                       # new in 2027
            5: mapset(5, 2, '2012-01-01', 80, 4, status='loved'),
            6: mapset(6, 6, '2026-12-31', 40, 2),                       # new after the last update of 2026
        }
        kept['starts'] = {2026: {'plays': {10: 600, 50: 70}, 'favs': {1: 60, 5: 1}},
                          2027: {'plays': {10: 900, 20: 250, 30: 4000, 50: 75}, 'favs': {1: 55, 2: 8, 3: 60, 5: 4}}}
        self.assertEqual(self.figures(kept, 2026, 'plays'), {1: (300 + 250, 1), 2: (250 + 5, 5)})
        self.assertEqual(self.figures(kept, 2027, 'plays'), {1: (100 + 50, 1), 2: (50 + 1000 + 20 + 5, 3), 6: (40, 6)})
        self.assertEqual(self.figures(kept, 2026, 'favs'), {1: (8 - 5, 2), 2: (3, 5)})
        self.assertEqual(self.figures(kept, 2027, 'favs'), {2: (10 + 3, 3), 6: (2, 6)})        # 1 lost more than they got
        self.assertEqual(self.figures(kept, 2018, 'plays'), {})
        kept['starts'][2028] = kept['starts'].pop(2027)     # a year nobody recorded: the one before still ends
        self.assertEqual(self.figures(kept, 2026, 'plays')[1], (300 + 250, 1))

    def test_plays_that_osu_started_again_when_a_loved_map_ranked(self):
        kept = {**state.new(), 'updated': 1_800_000_000, 'sets': {1: mapset(1, 1, '2026-06-04', 300, 9)},
                'starts': {2025: {'plays': {10: 9000}, 'favs': {1: 20}}, 2026: {'plays': {10: 9500}, 'favs': {1: 25}}}}
        self.assertEqual(self.figures(kept, 2025, 'plays'), {1: (500, 1)})
        self.assertEqual(self.figures(kept, 2026, 'plays'), {1: (300, 1)})
        self.assertEqual(self.figures(kept, 2026, 'favs'), {})     # those were really taken back

    def test_the_map_shown_is_the_set_that_gained_most(self):
        kept = {**state.new(), 'updated': 1_800_000_000, 'starts': {2026: {'plays': {}, 'favs': {}}}}
        one, many = mapset(1, 1, '2026-05-01', 100, 1), mapset(2, 1, '2026-05-01', 90, 1)
        many['maps'] += [many['maps'][0]._replace(id=21)]
        kept['sets'] = {1: one, 2: many}
        self.assertEqual(self.figures(kept, 2026, 'plays'), {1: (280, 2)})

    def test_the_first_update_of_a_year_writes_down_how_the_last_one_ended(self):
        world = small()                     # it is 28 December 2026 there
        site = Site(world)
        while time.gmtime(site.state()['updated']).tm_year == 2026:
            site.update(hours=5)
        self.assertIn('2027 starts from totals', site.log)
        self.assertNotIn('::warning::2027', site.log)
        plays = lambda s: {m.id: m.plays for b in s['sets'].values() for m in b['maps']}
        now, start = site.state(), site.state()['starts']
        self.assertTrue(all(now['updated'] <= page[2] for page in now['pages']), 'read before they are written down')
        old = {sid: b for sid, b in now['sets'].items() if b['ranked'] < '2027' and b['status'] in ('ranked', 'approved', 'loved')}
        self.assertLess(len(old), len(now['sets']), 'some are qualified, and theirs belong to 2027')
        self.assertEqual(start[2027], {'plays': plays({'sets': old}), 'favs': {sid: b['favs'] for sid, b in old.items()}})
        site.wait(8 * 24, every=24)
        world.advance(24)
        site.update()
        self.assertEqual(site.state()['starts'], start, 'written once')
        gained = sum(sum(modes) for _, _, modes, _ in site.files()['year/2027']['plays'])
        self.assertGreater(gained, 0)
        self.assertLess(gained, sum(plays(site.state()).values()) / 2)

    def test_a_new_day_waits_for_every_page_but_not_for_ever(self):
        world = small()
        site = Site(world)
        day = lambda: site.state()['done'].get('day', 0)
        midnight = site.state()['updated'] // 86400 * 86400 + 86400
        broken = lambda q: 500 if q.kind == 'search' else None
        world.sleep(midnight + 1800 - world.now.timestamp())
        site.update(fail=broken)
        self.assertLess(day(), midnight)
        site.update(hours=8, fail=broken)
        self.assertLess(day(), midnight, 'a late read is better than an old one')
        site.update(hours=14, fail=broken)
        self.assertEqual(day(), midnight)
        self.assertIn('::warning::The totals of today are older', site.log)

    def test_a_missed_start_is_taken_late_and_says_so_and_a_second_run_leaves_it(self):
        world = small()
        site = Site(world)
        world.sleep(20 * 86400)
        site.update()
        kept = site.state()
        del kept['starts'][2027]        # this code came too late
        site.saved = state.dump(kept)
        site.update(hours=1)
        self.assertIn('::warning::2027 starts', site.log)
        start = site.state()['starts'][2027]
        site.update(hours=24)
        self.assertEqual(site.state()['starts'][2027], start)

    def test_the_list_for_2026_is_whole_and_replaces_the_estimated_one(self):
        kept = state.new()
        seed.give_starts(kept)
        self.assertEqual(sorted(kept['starts']), [2024, 2025, 2026])
        sizes = [sum(start['plays'].values()) for _, start in sorted(kept['starts'].items())]
        self.assertEqual(sizes, sorted(sizes))
        with gzip.open(seed.STARTS[2026], 'rt') as f:
            whole = json.load(f)
        self.assertGreater(len(kept['starts'][2026]['plays']), 200_000)
        self.assertEqual(len(kept['starts'][2026]['favs']), len(whole['favs']))
        self.assertEqual(state.parse(state.dump(kept))['starts'], kept['starts'])
        kept['starts'] = {2026: {'plays': {1: 1}, 'favs': {}}}
        seed.give_starts(kept)
        self.assertEqual(len(kept['starts'][2026]['plays']), len(whole['plays']))


if __name__ == '__main__':
    unittest.main()
