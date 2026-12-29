"""What the boards should say, computed from a World's own state and not from any answer it gave.

The counting rules are written out again here on purpose, by someone who had not seen osuscan/.
boards(world) has the shape the scans before the hourly update published; `figures` brings it, and
the old golden file, to one form, and `figures_of_files` does the same with what we publish now.
"""
from collections import Counter, defaultdict

from fake_osu import STATES, iso

ORDER = ('osu', 'taiko', 'catch', 'mania')
BOARD, RANKED, NOMINATED = ('ranked', 'approved', 'loved'), ('ranked', 'approved'), ('ranked', 'approved', 'qualified')
ours = lambda mode: 'catch' if mode == 'fruits' else mode
top_mode = lambda c: min(c, key=lambda m: (-c[m], ORDER.index(m)))
live = lambda w, *st: [s for s in w.sets.values() if s.status in st and not s.deleted]
counted = lambda s: [m for m in s.maps if STATES[m.status] > 0]


def credits(s):
    """{(user, is host): {mode: difficulties}} of one set; the host always has it."""
    out = defaultdict(Counter)
    for m in counted(s):
        for uid in m.owners:
            out[uid, uid == s.host][ours(m.mode)] += 1
    if (s.host, True) not in out:
        out[s.host, True] = Counter(ours(m.mode) for m in counted(s))
    return out


def cover(sets):
    best = max(sets, key=lambda s: (s.plays, s.id), default=None)
    return best and [best.id, best.title, best.artist]


def newest(sets):
    """The latest nomination: what still waits to rank, then the last that ranked."""
    best = max(sets, key=lambda s: (s.status == 'qualified', iso(s.ranked or s.updated), s.id), default=None)
    return best and [best.id, best.title, best.artist]


def rows(w, tally, art):
    out = [{'osu_id': u, 'username': w.users[u].name, 'by_mode': dict(m), **({'map': c} if (c := cover(art[u])) else {})}
           for u, m in tally.items()]
    return sorted(out, key=lambda r: (-sum(r['by_mode'].values()), r['username'].lower()))


def nomination_mode(s, uid, rulesets, modes):
    """The one mode a nomination counts under: what osu! wrote down, or for old sets the best guess."""
    main = [ours(m) for m in s.eligible or ()]
    if rulesets:
        given = [ours(m) for m in rulesets]
        return next((m for m in main if m in given), given[0])
    present, modes = [ours(m.mode) for m in s.maps], [ours(m) for m in modes]
    return next((m for m in modes if m in main), None) or next((m for m in [*modes, *main] if m in present), present[0])


def boards(w):
    M = defaultdict(Counter)                                   # (user) -> plain figures
    split = defaultdict(lambda: defaultdict(Counter))          # field -> user -> modes
    art, own_art, years, hosts = defaultdict(list), defaultdict(list), {}, {}
    for s in live(w, *BOARD):
        loved = s.status == 'loved'
        for m in counted(s):
            for uid in m.owners:
                mode, own, lv = ours(m.mode), uid == s.host, m.status == 'loved'
                for ok, pc, maps, by, maps_by in (
                        (1, 'playcount', 'maps', 'by_mode', 'maps_by_mode'),
                        (lv, 'loved_playcount', 'loved_maps', 'loved_by_mode', 'loved_maps_by_mode'),
                        (own, 'own_playcount', 'own_maps', 'own_by_mode', 'own_maps_by_mode'),
                        (own and lv, 'own_loved_playcount', 'own_loved_maps', 'own_loved_by_mode', 'own_loved_maps_by_mode')):
                    if ok:
                        M[uid][pc] += m.plays; M[uid][maps] += 1
                        split[by][uid][mode] += m.plays; split[maps_by][uid][mode] += 1
                if not own:
                    e = hosts.setdefault(s.host, {}).setdefault(uid, {}).setdefault(mode, [0] * 5)
                    e[0] += m.plays; e[1] += 1
                    if lv: e[3] += m.plays; e[4] += 1
        year = years.setdefault(iso(s.ranked)[:4], {'sets': 0, 'ranked': defaultdict(Counter), 'gds': defaultdict(Counter), 'plays': defaultdict(Counter),
                                                    'art': defaultdict(list)}) if s.status in RANKED else None
        if year: year['sets'] += 1
        for (uid, own), modes in credits(s).items():
            mode = top_mode(modes)
            M[uid]['sets'] += 1; split['sets_by_mode'][uid][mode] += 1
            (own_art if own else art)[uid].append(s)
            if own:
                M[uid]['own_sets'] += 1; split['own_sets_by_mode'][uid][mode] += 1
                M[uid]['own_favs'] += s.favs; split['own_favs_by_mode'][uid][mode] += s.favs
                if loved: M[uid]['own_loved_favs'] += s.favs; split['own_loved_favs_by_mode'][uid][mode] += s.favs
            else:
                hosts[s.host][uid].setdefault(mode, [0] * 5)[2] += 1
            if year:
                year['ranked' if own else 'gds'][uid][mode] += 1
                year['art']['ranked' if own else 'gds', uid].append(s)
        for m in counted(s) if year else ():
            for uid in m.owners:
                year['plays'][uid][ours(m.mode)] += m.plays
    plain = ('playcount maps loved_playcount loved_maps own_playcount own_maps own_loved_playcount own_loved_maps sets '
             'own_sets own_favs own_loved_favs').split()
    mappers = []
    for uid in M:
        u = w.users[uid]
        row = {'osu_id': uid, 'username': u.name, **{k: M[uid][k] for k in plain}, **{k: dict(v[uid]) for k, v in split.items()}}
        if u.visible:
            row['profile_mapping_subs'] = u.subs
            for kind in ('ranked', 'loved', 'guest'):
                sets = w._listed(uid, kind)
                row[f'profile_{kind}_sets'] = len(sets)
                row[f'profile_{kind}_by_mode'] = dict(Counter(top_mode(credits(s)[uid, kind != 'guest']) for s in sets))
        else:
            row['no_profile'] = True
        mappers.append(row)
    mappers.sort(key=lambda r: -r['playcount'])
    first = lambda uid: cover(own_art[uid]) or cover(art[uid])
    for v in years.values():
        for uid in v['plays']: v['art']['plays', uid] = v['art']['ranked', uid] or v['art']['gds', uid]     # their own sets first
    years_out = {y: {'total_sets': v['sets'], **{b: rows(w, v[b], {u: v['art'][b, u] for u in v[b]}) for b in ('ranked', 'gds', 'plays')}}
                 for y, v in years.items()}

    noms, duos, bn_years, on = defaultdict(Counter), Counter(), defaultdict(lambda: defaultdict(Counter)), defaultdict(list)
    for s in live(w, *NOMINATED):
        mode = {uid: nomination_mode(s, uid, r, w.users[uid].modes) for uid, r in s.noms}
        may = {uid: [ours(m) for m in r] if r else [m for m in map(ours, w.users[uid].modes)
                                                    if m in map(ours, s.eligible or ())] or [mode[uid]] for uid, r in s.noms}
        for uid in mode:
            noms[uid][mode[uid]] += 1; on[uid].append(s)
            if s.status in RANKED: bn_years[iso(s.ranked)[:4]][uid][mode[uid]] += 1
        for a in mode:
            for b in mode:
                if a < b and set(may[a]) & set(may[b]):     # nominated in the same mode, once whatever the modes
                    duos[a, b] += 1
    out = {
        'mappers': {'total_sets_scanned': len(live(w, *BOARD)), 'total_mappers': len(mappers), 'mappers': mappers},
        'mapper_years': {'years': years_out},
        'mapper_art': {'maps': {u: c for u in M if (c := first(u))}},
        'gd_host_guests': {'hosts': {h: {'guests': g} for h, g in hosts.items()}},
        'leaderboard': {
                        'top_bns': sorted(({'osu_id': u, 'username': w.users[u].name, 'is_current': w.users[u].bn == 'current',
                                            'total': sum(m.values()), 'by_mode': dict(m), 'map': newest(on[u])} for u, m in noms.items()),
                                          key=lambda r: -r['total']),
                        'duos': duos},
        'bn_years': {'years': {y: {'noms': rows(w, t, {u: [s for s in on[u] if s.status in RANKED and iso(s.ranked)[:4] == y]
                                                       for u in t})} for y, t in bn_years.items()}},
    }
    return out


def figures(old):
    """{what: {who: figures}} from the old shape, zeros left out."""
    def less(a, *others):
        return +Counter({m: n - sum((o or {}).get(m, 0) for o in others) for m, n in (a or {}).items()})

    def board(rows):
        return {r['osu_id']: (r['username'], +Counter(r['by_mode']), r.get('map')) for r in rows or ()}

    out = {'mappers': {}, 'names': {}, 'subs': {}, 'profiles': {}}
    for r in old['mappers']['mappers']:
        uid, split = r['osu_id'], lambda k: r.get(k) or {}
        out['names'][uid] = r['username']
        out['mappers'][uid] = {
            'ownPlays': less(split('own_by_mode'), split('own_loved_by_mode')), 'ownLovedPlays': less(split('own_loved_by_mode')),
            'guestPlays': less(Counter(split('by_mode')) + Counter(split('own_loved_by_mode')), split('loved_by_mode'), split('own_by_mode')),
            'guestLovedPlays': less(split('loved_by_mode'), split('own_loved_by_mode')),
            'favs': less(split('own_favs_by_mode'), split('own_loved_favs_by_mode')), 'lovedFavs': less(split('own_loved_favs_by_mode'))}
        if 'profile_mapping_subs' in r:
            out['subs'][uid] = r['profile_mapping_subs']
            out['profiles'][uid] = {f'{k}Sets': (r[f'profile_{k}_sets'], less(split(f'profile_{k}_by_mode'))) for k in ('ranked', 'loved', 'guest')}
    out['art'] = {int(uid): list(c) for uid, c in old['mapper_art']['maps'].items()}
    out['nominators'] = board(old['leaderboard']['top_bns'])
    out['guests'] = {(int(h), int(g), m): (n[0], n[3]) for h, gs in old['gd_host_guests']['hosts'].items()
                     for g, modes in gs['guests'].items() for m, n in modes.items() if n[0]}
    for y, year in old['mapper_years']['years'].items():
        out[f'year {y}'] = {'sets': year['total_sets'], 'ranked': board(year.get('ranked')), 'gds': board(year.get('gds')), 'plays': board(year.get('plays')),
                            'noms': board((old['bn_years']['years'].get(y) or {}).get('noms'))}
    if isinstance(old['leaderboard']['duos'], Counter):
        out['duos'] = dict(old['leaderboard']['duos'])
    return out


def figures_of_files(files):
    """The same from what the hourly update publishes."""
    m, n = files['mappers'], files['nominators']
    at = lambda i, name: +Counter({mode: column[i] for mode, column in m['figures'][name].items()})
    out = {'names': dict(zip(m['id'], m['name'])), 'subs': dict(zip(m['id'], m['subs'])), 'art': files['art'],
           'mappers': {uid: {f: at(i, f) for f in ('ownPlays', 'ownLovedPlays', 'guestPlays', 'guestLovedPlays', 'favs', 'lovedFavs')}
                       for i, uid in enumerate(m['id'])},
           'profiles': {uid: {f: (sum(at(i, f).values()) + m['extra'][f].get(i, 0), at(i, f)) for f in ('rankedSets', 'lovedSets', 'guestSets')}
                        for i, uid in enumerate(m['id'])},
           'nominators': {uid: (n['name'][i], +Counter({mode: c[i] for mode, c in n['figures'].items()}), n['art'][i])
                          for i, uid in enumerate(n['id'])},
           'guests': {(host, g, mode): (cell[0], cell[2]) for name, shard in files.items() if name.startswith('guests/')
                      for host, gs in shard.items() for g, modes in gs.items() for mode, cell in modes.items() if cell[0]},
           'duos': Counter()}
    first, second, _, counts, ids, *_ = files['duos']
    for a, b, count in zip(first, second, counts):
        out['duos'][ids[a], ids[b]] += count
    for name, year in files.items():
        if name.startswith('year/') and year['sets']:
            out[f'year {name[5:]}'] = {'sets': year['sets'], **{board: {
                uid: (who, +Counter(dict(zip(ORDER, modes))), art) for uid, who, modes, art in year[board]}
                for board in ('ranked', 'gds', 'noms', 'plays')}}
    return out


def differences(theirs, ours, skip=()):
    """[what, who, theirs, ours] for each figure of `theirs` that `ours` does not repeat."""
    found = []
    for what, table in theirs.items():
        for who in table.keys() | (ours.get(what, {}).keys() if what not in ('subs', 'profiles') else set()):
            a, b = table.get(who), ours.get(what, {}).get(who)
            if a != b and what not in skip:
                found.append([what, who, a, b])
    return found


def home(w, uid):
    """The four home scans of one user: {scan: {other user: (count, loved, last date)}}."""
    day = lambda t: iso(t)[:10]
    def table(pairs):
        out = {}
        for other, s, date in pairs:
            n, lv, last = out.get(other, (0, 0, ''))
            out[other] = (n + 1, lv + (s.status == 'loved'), max(last, day(date)))
        return out
    mine = [w.sets[i] for i in w.hosted[uid] if not w.sets[i].deleted]
    counted_sets = [s for s in mine if s.status in (*BOARD, 'qualified')]
    return {
        'guests': table((g, s, s.ranked or s.updated) for s in counted_sets for g in {u for m in counted(s) for u in m.owners} - {uid}),
        'nominators': table((n, s, s.ranked) for s in mine if s.status in NOMINATED for n, _ in s.noms),
        'nominated': table((s.host, s, s.ranked) for i in w.nominated[uid] for s in [w.sets[i]] if s.status in NOMINATED and not s.deleted),
        'hosts': table((s.host, s, s.ranked) for s in w._listed(uid, 'guest')),
    }
