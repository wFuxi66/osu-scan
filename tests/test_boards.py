"""The two files with ready-made figures, `top` and `home`, against the truth."""
import unittest
from collections import Counter
from datetime import datetime, timezone

import truth
from helpers import Site, reveal, small
from osuscan import boards

FIGURES = {'mappers': ('mappers', ['ownPlays', 'ownLovedPlays', 'guestPlays', 'guestLovedPlays']),
           'favs': ('mappers', ['favs', 'lovedFavs']), 'sets': ('profiles', ['rankedSets', 'lovedSets', 'guestSets'])}


class TopTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        world = small()
        reveal(world)
        site = Site(world)
        kept = site.state()
        # Two sets on a profile that nobody can point to still count in the total.
        cls.lucky = next(iter(uid for uid, p in kept['people'].items() if not p['gone'] and p['subs']))
        kept['people'][cls.lucky]['extra'] = {'ranked': 2}
        cls.files, _ = boards.build(kept)
        cls.sets = kept['sets']
        old = truth.boards(world)
        true = truth.figures(old)
        total = lambda f: sum(f.values()) if isinstance(f, Counter) else f[0]
        cls.true = {board: {uid: sum(total(f[name]) for name in names) for uid, f in true[what].items()}
                    for board, (what, names) in FIGURES.items()}
        for row in old['mappers']['mappers']:       # a hidden account has no profile to compare with
            cls.true['sets'].setdefault(row['osu_id'], row['sets'])
        cls.true['sets'][cls.lucky] += 2
        cls.true['subs'] = true['subs']
        cls.true['bns'] = {uid: sum(n[1].values()) for uid, n in true['nominators'].items()}
        cls.years = {name[5:]: year for name, year in true.items() if name.startswith('year ')}

    def test_figures_and_places_of_every_board(self):
        for board, figures in self.true.items():
            figures = {uid: n for uid, n in figures.items() if n}
            top = self.files['top'][board]
            self.assertEqual(top['total'], len(figures), board)
            self.assertEqual([r['on'][board][0] for r in top['rows']], sorted(figures.values(), reverse=True)[:100])
            for row in top['rows']:
                for other, (n, place) in row['on'].items():
                    self.assertEqual(n, self.true[other][row['id']], (board, other))
                    self.assertEqual(place, 1 + sum(v > n for v in self.true[other].values()), (board, other))

    def test_home_shows_the_first_of_each_board(self):
        home = self.files['home']
        for row in home['all_time']:
            best = self.files['top'][row['board']]['rows'][0]
            self.assertEqual((row['id'], row['v']), (best['id'], best['on'][row['board']][0] if 'on' in best else best['v']))
        self.assertEqual(len(home['all_time']), 6)
        for board, rows in home['boards'].items():
            best = sorted((sum(modes.values()) for _, modes, _ in self.years[str(home['year'])][board].values()), reverse=True)
            self.assertEqual([r['v'] for r in rows], best[:5], board)

    def test_home_shows_the_map_each_category_is_about(self):
        rows = {row['board']: row for row in self.files['home']['all_time']}
        shown = [(sid, s) for sid, s in self.sets.items() if s['title'] and not s['nsfw']]
        favourite, duo = rows['favs'], rows['duos']
        hosted = {sid: s['favs'] for sid, s in shown if s['host'] == favourite['id'] and s['status'] in boards.BOARDS}
        self.assertEqual(hosted[favourite['art'][0]], max(hosted.values()))
        together = {sid: s['plays'] for sid, s in shown
                    if {duo['id'], duo['id2']} <= set(s['noms']) and s['status'] in boards.NOMINATED}
        self.assertEqual(together[duo['art'][0]], max(together.values()))

    def test_january_opens_on_the_year_that_just_ended(self):
        for date, year in (((2026, 12, 31), 2026), ((2027, 1, 31), 2026), ((2027, 2, 1), 2027)):
            self.assertEqual(boards.featured_year(datetime(*date, tzinfo=timezone.utc)), year)


if __name__ == '__main__':
    unittest.main()
