"""The two files with ready-made figures, `top` and `home`, against the truth."""
import unittest
from collections import Counter
from datetime import datetime, timezone

import truth
from helpers import Site, reveal, small
from osuscan import boards, state
from osuscan.rules import Map

FIGURES = {'mappers': ('mappers', ['ownPlays', 'ownLovedPlays', 'guestPlays', 'guestLovedPlays']),
           'favs': ('mappers', ['favs', 'lovedFavs']), 'sets': ('profiles', ['rankedSets', 'lovedSets'])}



def titles(files):
    """{mapset: [title, artist]}, each looked for where the page looks: static/boards.js, needTitle."""
    parts = [f for name, f in sorted(files.items()) if name.startswith('titles/')]
    named = {sid: name for part in parts for sid, *name in part}
    assert all(sid in {i for i, *_ in parts[sid % len(parts)]} for sid in named)
    return named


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
            cls.true['sets'].setdefault(row['osu_id'], row['own_sets'])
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
        for board in ('ranked', 'gds', 'noms'):
            rows = home['boards'][board]
            best = sorted((sum(modes.values()) for _, modes, _ in self.years[str(home['year'])][board].values()), reverse=True)
            self.assertEqual([r['v'] for r in rows], best[:5], board)

    def test_each_board_shows_the_map_it_is_about(self):
        shown = {sid: s for sid, s in self.sets.items() if s['title']}
        nominated = {sid: s for sid, s in shown.items() if s['status'] in boards.NOMINATED}

        def newest(people):
            return max(((s['status'] == 'qualified', s['ranked'] or s['updated'], sid)
                        for sid, s in nominated.items() if people <= set(s['noms'])), default=[None])[-1]

        def favourite(uid):
            return max(((s['favs'], sid) for sid, s in shown.items()
                        if s['host'] == uid and s['status'] in boards.BOARDS), default=[None])[-1]

        top = self.files['top']
        # Two people can share sets in several modes: each of those rows is about its own mode.
        modes = Counter((r['id'], r['id2']) for r in top['duos']['rows'])
        for board, wanted in (('bns', lambda r: newest({r['id']})), ('favs', lambda r: favourite(r['id'])),
                              ('duos', lambda r: newest({r['id'], r['id2']}))):
            rows = [r for r in top[board]['rows'] if board != 'duos' or modes[r['id'], r['id2']] == 1]
            self.assertGreater(len(rows), 5)
            for row in rows:
                self.assertEqual(row['art'] and row['art'][0], wanted(row), (board, row['id']))
        for row in self.files['home']['all_time']:
            self.assertEqual(row['art'], top[row['board']]['rows'][0]['art'], row['board'])

    def test_the_whole_boards_show_the_same_maps_and_can_name_them(self):
        mappers, duos, top = self.files['mappers'], self.files['duos'], self.files['top']
        place = {uid: i for i, uid in enumerate(mappers['id'])}
        named = titles(self.files)
        for row in top['favs']['rows']:
            other = mappers['favCover'].get(place[row['id']])
            self.assertEqual(row['art'] and row['art'][0], other or mappers['cover'][place[row['id']]] or None)
        first, second, modes, _, ids, newest, *_ = duos
        art = {(ids[a], ids[b], boards.MODES[m]): sid for a, b, m, sid in zip(first, second, modes, newest)}
        for row in top['duos']['rows']:
            self.assertEqual(row['art'][0] if row['art'] else 0, art[row['id'], row['id2'], row['mode']])
        for shown in newest, mappers['cover'], mappers['favCover'].values():
            self.assertLessEqual(set(shown) - {0}, named.keys())
        self.assertEqual(named, {sid: [s['title'], s['artist']] for sid, s in self.sets.items() if sid in named})

    def test_duos_with_and_without_others_and_trios(self):
        def mapset(day, *noms, mode='osu'):
            return {'title': 't', 'artist': 'a', 'creator': 'h', 'host': 9, 'status': 'ranked', 'ranked': f'2020-01-0{day}T00:00:00Z',
                    'updated': '', 'favs': 0, 'plays': 1, 'noms': {uid: mode for uid in noms}, 'noms_sure': True,
                    'maps': [Map(day, mode, 'ranked', 1, 9, '', [9])]}
        kept = state.new()
        kept['updated'] = 1_800_000_000
        kept['people'] = {uid: state.person(f'n{uid}') for uid in (1, 2, 3, 4, 9)}
        kept['sets'] = {1: mapset(1, 1, 2), 2: mapset(2, 1, 2, 3), 3: mapset(3, 1, 2, 3, 4), 4: mapset(4, 1, 3, mode='taiko')}
        # Someone else nominated another mode of it: the two were still the only ones in theirs.
        both = mapset(5, 2, 4)
        kept['sets'][5] = {**both, 'maps': both['maps'] + [Map(50, 'taiko', 'ranked', 1, 9, '', [9])],
                           'noms': {2: 'osu', 4: 'osu', 3: 'taiko'}}
        files, _ = boards.build(kept)
        first, second, modes, counts, ids, newest, alone, other, trios = files['duos']
        name = lambda *places: tuple(sorted(ids[p] for p in places))
        rows = {(name(a, b), boards.MODES[m]): (n, sid, only, other.get(i, sid if only else 0)) for i, (a, b, m, n, sid, only)
                in enumerate(zip(first, second, modes, counts, newest, alone))}
        self.assertEqual(rows[(1, 2), 'osu'], (3, 3, 1, 1), 'three sets, one of them with nobody else')
        self.assertEqual(rows[(1, 3), 'osu'], (2, 3, 0, 0), 'never only the two of them')
        self.assertEqual(rows[(1, 3), 'taiko'], (1, 4, 1, 4))
        self.assertEqual(rows[(2, 4), 'osu'], (2, 5, 1, 5))
        three = {(name(a, b, c), boards.MODES[m]): (n, sid) for a, b, c, m, n, sid in zip(*trios)}
        self.assertEqual(three, {((1, 2, 3), 'osu'): (2, 3), ((1, 2, 4), 'osu'): (1, 3),
                                 ((1, 3, 4), 'osu'): (1, 3), ((2, 3, 4), 'osu'): (1, 3)})
        self.assertLessEqual({*newest, *other.values(), *trios[5]} - {0}, titles(files).keys())

    def test_a_name_someone_took_over_leads_to_the_new_owner(self):
        for order in ((1, 2), (2, 1)):
            kept = {**state.new(), 'updated': 1_800_000_000}
            named = {1: 500, 2: 900}        # 1 was called Name when last asked, 2 is now
            kept['people'] = {uid: {**state.person('Name'), 'named': named[uid]} for uid in order}
            files, _ = boards.build(kept)
            self.assertEqual([f['name'] for n, f in files.items() if n.startswith('ids/') and f], [2], order)

    def test_january_opens_on_the_year_that_just_ended(self):
        for date, year in (((2026, 12, 31), 2026), ((2027, 1, 31), 2026), ((2027, 2, 1), 2027)):
            self.assertEqual(boards.featured_year(datetime(*date, tzinfo=timezone.utc)), year)


if __name__ == '__main__':
    unittest.main()
