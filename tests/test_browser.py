"""The boards the browser works out, by running static/*.js in Node with a page that only pretends (browser.js)."""
import json
import os
import re
import subprocess
import unittest
from collections import Counter

import truth
from helpers import Site, reveal, small
from osuscan import boards
from test_app import WebCase

BOARDS = ('mappers', 'sets', 'favs', 'subs', 'bns', 'duos')


def expected(world, board, mode, scope, loved, left_out):
    """{who: figure} straight from the world, one map after the other, with no split by mode or by host in between."""
    total, statuses = Counter(), truth.BOARD if loved else truth.RANKED
    fits = lambda own: scope != ('guest' if own else 'own')
    if board == 'mappers':
        for s in truth.live(world, *truth.BOARD):
            for m in truth.counted(s):
                for uid in m.owners if m.status in statuses and mode in ('all', truth.ours(m.mode)) else ():
                    if fits(uid == s.host) and (uid == s.host or s.host not in left_out):
                        total[uid] += m.plays
        return +total
    listed = {uid for s in truth.live(world, *truth.BOARD) for uid, _ in truth.credits(s)}
    for s in truth.live(world, *truth.BOARD, 'qualified'):
        for (uid, own), modes in truth.credits(s).items():
            if uid not in listed or mode not in ('all', truth.top_mode(modes)) or own and s.status == 'loved' and not loved:
                continue
            if board == 'favs':
                total[uid] += s.favs if own and s.status != 'qualified' else 0
            elif fits(own) and (own or s.host not in left_out):
                total[uid] += 1
    return +total


class BrowserTests(WebCase):
    @classmethod
    def setUpClass(cls):
        world = small()
        reveal(world)
        kept = Site(world).state()
        # Two sets on a profile that nobody can point to still count in the total.
        cls.lucky = next(uid for uid, p in kept['people'].items() if not p['gone'] and p['subs'])
        kept['people'][cls.lucky]['extra'] = {'ranked': 2}
        kept['starts'] = {2026: {'plays': {m.id: m.plays // 2 for s in kept['sets'].values() for m in s['maps']},
                                 'favs': {sid: s['favs'] // 2 for sid, s in kept['sets'].items()}}}
        cls.files, _ = boards.build(kept)

    def test_the_pages_work_out_the_right_figures(self):
        guests = Counter({h: len(g) for name, shard in self.files.items() if name.startswith('guests/') for h, g in shard.items()})
        hosts = [int(h) for h, _ in guests.most_common(3)]
        cases = []
        for board in ('mappers', 'sets', 'favs'):
            for mode in ('all', *truth.ORDER):
                for scope in ('all', 'own', 'guest') if board != 'favs' else (None,):
                    for loved in (True, False):
                        for out in ([], hosts):
                            figures = expected(self.world, board, mode, scope, loved, out)
                            if board == 'sets' and mode == 'all' and scope != 'guest':
                                figures[self.lucky] += 2
                            cases.append([board, mode, scope, loved, bool(out), figures])
        nominators, (first, second, modes, counts, ids, _, alone, _, trios) = self.files['nominators'], self.files['duos']
        for mode in ('all', *truth.ORDER):
            fits = truth.ORDER if mode == 'all' else (mode,)
            totals = [sum(split) for split in zip(*(nominators['figures'][m] for m in fits))]
            cases.append(['bns', mode, None, True, False, {uid: n for uid, n in zip(nominators['id'], totals) if n}])
            for group, columns in (('all', (first, second, modes, counts)), ('two', (first, second, modes, alone)), ('trios', trios[:5])):
                cases.append(['duos', mode, group, True, False, {','.join([*(str(ids[p]) for p in people), truth.ORDER[m]]): n
                              for *people, m, n in zip(*columns) if n and truth.ORDER[m] in fits}])
        pages = {b: json.loads(re.search(r'id="page">(.*?)</script>', self.ask(f'/leaderboard?board={b}').text, re.S)[1]) for b in BOARDS}
        years = json.loads(re.search(r'id="page">(.*?)</script>', self.ask('/years').text, re.S)[1])
        answers = {address: self.ask(address).get_json()
                   for address in [*pages['mappers']['files'].values(), *pages['mappers']['titles'], years['files']['2010'], years['files']['2026'], *(f'/api/host_guests/{h}' for h in hosts)]}
        here = os.path.dirname(os.path.abspath(__file__))
        ran = subprocess.run(['node', os.path.join(here, 'browser.js')], capture_output=True, encoding='utf-8', timeout=60,
                             input=json.dumps({'pages': pages, 'yearsPage': years, 'answers': answers, 'hosts': hosts, 'cases': cases}))
        self.assertEqual(ran.returncode, 0, ran.stdout + ran.stderr)
