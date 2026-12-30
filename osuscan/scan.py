"""The four scans of the home page: who someone maps with.

The answer comes from our own data. osu! is asked for the profile, which says who this is and
how many mapsets they have, and for more only when that count moved since the last update.
"""
from .osu import IDS_PER_CALL, Busy, NotFound, Unreadable
from .rules import COUNTED, NOMINATED, record, tells_name

# {scan: (which of their mapsets, the profile lists that show those, whom to count)}
SCANS = {
    'gd': ('hosted', ('ranked', 'loved'), 'guests'),
    'nominators': ('hosted', ('ranked',), 'nominators'),
    'gd_hosts': ('guest', ('guest',), 'host'),
    'bn': ('nominated', ('nominated',), 'host'),
}
MOST_PAGES = 5              # of a list, 100 mapsets each, newest first
MOST_SINGLE_READS = 10      # new mapsets whose own page is read for one visitor


def find_person(osu, published, who):
    """(id, name, profile, whether osu! was silent) of a typed name, or of an id given as a number.

    Without a profile we still know the person, from the last update.
    """
    typed, guessed = str(who), False
    if not typed.strip('.'):        # osu! would read it as a path, not as a name
        raise NotFound(typed)
    try:
        try:
            profile = osu.profile(typed, 'id' if isinstance(who, int) else 'username')
        except NotFound:            # only a real "no such name" makes digits an id
            if isinstance(who, int) or not typed.isdigit():
                raise
            profile = osu.profile(typed, 'id')
        return profile['id'], profile['username'], profile, False
    except Unreadable as e:
        uid = who if isinstance(who, int) else published.id_of(typed)
        if uid is None and typed.isdecimal() and len(typed) < 12:
            uid, guessed = int(typed), True     # it can be someone's name as well
        name = published.person(uid)[1].get(uid) if uid else None
        if not name:
            raise
        return uid, name, None, guessed or not isinstance(e, Busy)


def scan(osu, published, mode, who):
    """Raises NotFound for an unknown person, Unreadable or StoreError when nothing can be said."""
    kind, lists, whom = SCANS[mode]
    uid, name, profile, silent = find_person(osu, published, who)
    known, names, titles = published.person(uid)
    sets = {s[0]: s for s in known[kind]}       # [id, loved, date, ...] as boards.people_files writes them
    if mode == 'nominators':
        sets = {sid: s for sid, s in sets.items() if not s[1]}
    # With many visitors the last update alone answers: complete, and an hour old at most.
    unread, truncated = 0, silent
    for listing in lists if profile else ():
        listed = profile.get(f'{listing}_beatmapset_count')
        if listed is None:          # not the same as 0: nothing says whether we have them all
            truncated = True
            continue
        ours = {sid for sid, s in sets.items() if kind != 'hosted' or s[1] == (listing == 'loved')}
        new, gone, complete = changes(osu, uid, listing, ours, listed, known['extra'].get(listing, 0))
        truncated |= not complete
        for sid in gone:
            del sets[sid]
        fresh, failed = read_new(osu, new, whom, names)
        sets.update(fresh)
        titles.update((sid, [new[sid]['title'], new[sid]['artist']]) for sid in fresh if new[sid].get('title'))
        unread += failed
    return {'mode': mode, 'id': uid, 'name': name, 'rows': count(sets.values(), whom, names, known.get('best', {}).get(mode, {}), titles),
            'sets': len(sets) + unread, 'unread': unread, 'truncated': truncated}


def changes(osu, uid, listing, ours, listed, extra=0):
    """What osu! lists beyond `ours` ({id: mapset}), what it no longer lists, and whether nothing
    new can be missing. Costs nothing while the count is the one we have.

    In a very long list, what left it is only found by the next update.
    """
    # `extra` is what osu! counts and nobody can point to: known since the last update.
    theirs, new, offset, count = set(), {}, 0, listed - extra
    if count == len(ours):
        return new, set(), True
    try:
        for _ in range(MOST_PAGES):
            page = osu.listing(uid, listing, offset)
            theirs.update(s['id'] for s in page)
            new.update((s['id'], s) for s in page if s['id'] not in ours and s['status'] in COUNTED)
            if len(ours) + len(new) == count and not ours - theirs or len(page) < 100:
                # A mapset can slip between two pages: only a list as long as the count shows who left.
                return new, ours - theirs if len(theirs) >= listed else set(), True
            if len(ours) + len(new) == count and count > len(theirs):
                return new, set(), True         # newest first: the new ones explain the count
            offset += len(page)
    except Busy:
        pass
    except (Unreadable, NotFound):
        return new, set(), False
    return new, set(), len(ours) + len(new) >= count


def learn(names, users):
    for user in users:
        if tells_name(user, names.get(user.get('id'))):
            names[user['id']] = user['username']


def read_new(osu, answers, whom, names):
    """({id: mapset as we store them}, how many could not be read) for sets newer than our data."""
    found, failed = {}, 0
    if whom == 'guests':
        ids = [b['id'] for s in answers.values() for b in s.get('beatmaps') or []]
        owners = {}
        try:
            for i in range(0, len(ids), IDS_PER_CALL):
                owners.update((b['id'], b.get('owners')) for b in osu.beatmaps(ids[i:i + IDS_PER_CALL]))
        except (Unreadable, NotFound):
            pass
        for s in answers.values():
            for b in s.get('beatmaps') or []:
                if owners.get(b['id']) is not None:
                    b['owners'] = owners[b['id']]
                    learn(names, b['owners'])
    for n, (sid, answer) in enumerate(answers.items()):
        try:
            if whom == 'nominators':
                if n >= MOST_SINGLE_READS:
                    raise Unreadable('too many new mapsets')
                answer = osu.mapset(sid)
                learn(names, answer.get('related_users') or [])
            bset = record(answer)
            if whom == 'guests' and any(m.owners is None for m in bset['maps']):
                raise Unreadable('authors')
        except (Unreadable, NotFound):
            failed += 1
            continue
        if whom == 'host' and answer.get('creator'):
            names.setdefault(answer['user_id'], answer['creator'])
        found[sid] = entry(sid, bset, whom)
    return found, failed


def entry(sid, bset, whom):
    """A mapset as the site keeps it: [id, loved, date, guests, nominators] or [id, loved, date, host]."""
    loved, date = int(bset['status'] == 'loved'), (bset['ranked'] or bset['updated'])[:10]
    if whom == 'host':
        return [sid, loved, date, bset['host']]
    guests = {}
    for m in bset['maps']:
        for uid in m.makers if m.counted else ():
            if uid != bset['host']:
                guests[uid] = date
    noms = sorted(bset['noms']) if bset['status'] in NOMINATED else []
    return [sid, loved, date, list(guests.items()), noms]


def count(sets, whom, names, best, titles):
    """One row per person, everyone once per mapset, most mapsets first.

    The picture is their most played mapset together: `best`, {person: set id}, from the last update.
    """
    rows, shared = {}, {}
    for s in sets:
        people = s[3] if whom == 'guests' else [(uid, s[2]) for uid in (s[4] if whom == 'nominators' else [s[3]])]
        for uid, date in people:
            row = rows.setdefault(uid, {'id': uid, 'name': names.get(uid) or f'Unknown_{uid}',
                                        'v': 0, 'loved': 0, 'last': ''})
            row['v'] += 1
            row['loved'] += s[1]
            row['last'] = max(row['last'], date)
            shared.setdefault(uid, {})[s[0]] = date
    for uid, row in rows.items():
        theirs, sid = shared[uid], best.get(str(uid))
        if sid in theirs or len(theirs) == 1:
            sid = sid if sid in theirs else next(iter(theirs))
            row['art'] = [sid, *titles.get(sid, ())]
        else:       # not known, or gone since: the newest, without a title that would call it the most played
            row['art'] = [max(theirs, key=lambda s: (theirs[s], s))]
    return sorted(rows.values(), key=lambda r: (-r['v'], r['name'].lower()))
