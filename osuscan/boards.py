"""Every file the site reads, computed from the state alone, so one map changing changes them all.

Lists are stored column by column: the same figures take a third of the space.
"""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import combinations
from zlib import crc32

from .rules import BOARDS, COUNTED, MODES, NOMINATED, RANKED, credits, nomination_modes
from .scan import entry

FIRST_YEAR = 2007       # the year osu! ranked its first mapsets
SHARDS = {'guests': 32, 'people': 128, 'ids': 32, 'titles': 64}
# The figures of a mapper, each split by mode. `guest*` is their work on other people's sets.
PLAYS = ('ownPlays', 'ownLovedPlays', 'guestPlays', 'guestLovedPlays')
HOSTED = ('rankedSets', 'lovedSets')
SETS = HOSTED + ('guestSets',)
FAVS = ('favs', 'lovedFavs')
TOP = 100               # rows of each board a page can show before the whole board is there
GAINED = ('plays', 'favs')                      # what a year added, on maps of any age: see state['starts']
YEARLY = ('ranked', 'gds', 'noms') + GAINED     # the boards of a year
EXTRA = {'rankedSets': 'ranked', 'lovedSets': 'loved', 'guestSets': 'guest'}


def shard(kind, key):
    """The file that holds this person or mapset (by id) or this name (in lower case)."""
    number = key if isinstance(key, int) else crc32(key.encode())
    return f'{kind}/{number % SHARDS[kind]:02x}'


def featured_year(now=None):
    """The year the site opens on: through January, the one that just ended."""
    now = now or datetime.now(timezone.utc)
    return now.year - 1 if now.month == 1 else now.year


class Tally:
    """One walk over all mapsets."""

    def __init__(self, state):
        self.people = state['people']
        self.mappers = defaultdict(Counter)     # {person: {(figure, mode): n}}
        self.on_board = set()                   # a qualified set alone puts nobody on a board
        self.art = {}                           # {person: (is host, plays, set id)}
        self.guests = {}                        # {host: {guest: {mode: [plays, sets, loved plays]}}}
        self.nominated = defaultdict(Counter)   # {person: {mode: n}}
        self.fav_art = {}                       # {host: (favourites, set id)}
        self.nominated_art = {}                 # {person: (still qualified, date, set id)}, their newest
        # Who nominated together: {(person, person, mode): [sets, their newest as in nominated_art]}.
        self.duos, self.only_two, self.trios = {}, {}, {}
        self.years, self.starts = {}, state['starts']
        self.sets = state['sets']
        for sid, bset in self.sets.items():
            if bset['status'] in COUNTED:
                self.add_mapset(sid, bset)
            if bset['status'] in NOMINATED and bset['noms']:
                self.add_nominations(sid, bset)

    def name(self, uid):
        """A placeholder tells the page which of the two it is: gone, or not read yet."""
        known = self.people.get(uid) or {}
        return known.get('name') or (f'User_{uid}' if known.get('gone') else f'Unknown_{uid}')

    def title(self, sid):
        return [sid, self.sets[sid]['title'], self.sets[sid]['artist']]

    def art_of(self, best):
        """The cover shown behind someone: [set id, title, artist] of a tuple that ends in a set id."""
        return self.title(best[-1]) if best else None

    def gained(self, kind, key, now, bset):
        """{year: plays or favourites it got during it}, for the years whose start we know."""
        found = {}
        for year, start in self.starts.items():
            after = min((y for y in self.starts if y > year), default=None)
            end = self.starts[after][kind].get(key) if after else now
            # Not there at the start: new since then or in the last days before it, else a map we know nothing about.
            before = start[kind].get(key, 0 if bset['ranked'] >= f'{year - 1}-12' else end)
            if kind == 'plays' and end is not None and end < before:
                before = 0      # osu! starts a map's plays again when it ranks after it was loved
            if end is not None and end != before:
                found[year] = end - before
        return found

    def year(self, number):
        return self.years.setdefault(number, {
            'sets': 0, **{board: defaultdict(Counter) for board in YEARLY}, 'art': {board: {} for board in YEARLY}})

    def add_mapset(self, sid, bset):
        host, loved, public = bset['host'], bset['status'] == 'loved', bset['status'] in BOARDS
        year = self.year(int(bset['ranked'][:4])) if bset['status'] in RANKED and bset['ranked'] else None
        if year:
            year['sets'] += 1
        cover = (bset['plays'], sid) if bset['title'] and public else None

        for uid, mode in credits(bset).items():
            own = uid == host
            self.mappers[uid]['guestSets' if not own else 'lovedSets' if loved else 'rankedSets', mode] += 1
            if not own:
                self.guest(host, uid, mode)[1] += 1
            if not public:
                continue
            self.on_board.add(uid)
            if cover:
                self.art[uid] = max(self.art.get(uid, ()), (own, *cover))
            if own:     # people favourite a set, not a difficulty, so only its host gets them
                self.mappers[uid]['lovedFavs' if loved else 'favs', mode] += bset['favs']
                if cover:
                    self.fav_art[uid] = max(self.fav_art.get(uid, ()), (bset['favs'], sid))
                for y, n in self.gained('favs', sid, bset['favs'], bset).items():
                    then = self.year(y)
                    then['favs'][uid][mode] += n
                    if cover:
                        then['art']['favs'][uid] = max(then['art']['favs'].get(uid, ()), (n, sid))
            if year:
                board = 'ranked' if own else 'gds'
                year[board][uid][mode] += 1
                if cover:
                    year['art'][board][uid] = max(year['art'][board].get(uid, ()), cover)

        played = defaultdict(Counter)       # {year: {person: plays this set brought them}}
        for m in bset['maps'] if public else ():
            if not m.counted:
                continue
            for uid in m.makers:        # a collab counts in full for everyone on it
                own, loved_map = uid == host, m.status == 'loved'
                self.mappers[uid][PLAYS[2 * (not own) + loved_map], m.mode] += m.plays
                if not own:
                    cell = self.guest(host, uid, m.mode)
                    cell[0] += m.plays
                    cell[2] += m.plays * loved_map
            for y, n in self.gained('plays', m.id, m.plays, bset).items():
                for uid in m.makers:
                    self.year(y)['plays'][uid][m.mode] += n
                    played[y][uid] += n
        for y, people in played.items() if cover else ():
            best = self.year(y)['art']['plays']
            for uid, n in people.items():
                # Their own set first, as over all years: else one map fills the board with its guests.
                best[uid] = max(best.get(uid, ()), (uid == host, n, sid))

    def guest(self, host, uid, mode):
        return self.guests.setdefault(host, {}).setdefault(uid, {}).setdefault(mode, [0, 0, 0])

    def add_nominations(self, sid, bset):
        modes = {uid: nomination_modes(bset, uid, (self.people.get(uid) or {}).get('modes', ()))
                 for uid in sorted(bset['noms'])}
        year = self.year(int(bset['ranked'][:4])) if bset['status'] in RANKED and bset['ranked'] else None
        cover = (bset['plays'], sid) if bset['title'] else None
        # osu! does not date a nomination. What still waits to rank was nominated after what already has.
        latest = (bset['status'] == 'qualified', bset['ranked'] or bset['updated'], sid)
        for uid, (mode, *_) in modes.items():
            self.nominated[uid][mode] += 1
            if cover:
                self.nominated_art[uid] = max(self.nominated_art.get(uid, ()), latest)
            if year:
                year['noms'][uid][mode] += 1
                if cover:
                    year['art']['noms'][uid] = max(year['art']['noms'].get(uid, ()), cover)
        for size, groups in (2, self.duos), (3, self.trios):
            for group in combinations(modes, size):
                shared = next((m for m in modes[group[0]] if all(m in modes[uid] for uid in group)), None)
                if not shared:
                    continue
                alone = size == 2 and sum(shared in theirs for theirs in modes.values()) == 2
                for counted in (groups, self.only_two) if alone else (groups,):
                    known = counted.setdefault((*group, shared), [0, ()])
                    known[0] += 1
                    if cover:
                        known[1] = max(known[1], latest)

    # ---- The files ----

    def mappers_file(self):
        ids = sorted(self.on_board, key=lambda uid: (-sum(
            self.mappers[uid][f, m] for f in PLAYS for m in MODES), uid))
        return {
            'sets': sum(s['status'] in BOARDS for s in self.sets.values()),
            'id': ids, 'name': [self.name(uid) for uid in ids],
            'subs': [self.people.get(uid, {}).get('subs', 0) for uid in ids],
            'cover': [self.art[uid][-1] if uid in self.art else 0 for uid in ids],
            # Most people's favourite is their most played one too: only the others, by place.
            'favCover': {i: sid for i, uid in enumerate(ids) if (sid := self.other_favourite(uid))},
            'figures': {f: {m: [self.mappers[uid][f, m] for uid in ids] for m in MODES} for f in PLAYS + SETS + FAVS},
            # Sets a profile counts and nobody can point to: in the total, under no mode.
            'extra': {f: {i: n for i, uid in enumerate(ids) if (n := self.people.get(uid, {}).get(
                'extra', {}).get(kind))} for f, kind in EXTRA.items()},
        }

    def nominators_file(self):
        ids = self.nominators()
        return {
            'sets': sum(s['status'] in NOMINATED and bool(s['noms']) for s in self.sets.values()),
            'id': ids, 'name': [self.name(uid) for uid in ids],
            'art': [self.art_of(self.nominated_art.get(uid)) for uid in ids],
            'figures': {m: [self.nominated[uid][m] for uid in ids] for m in MODES},
        }

    def nominators(self):
        return sorted(self.nominated, key=lambda uid: (-sum(self.nominated[uid].values()), uid))

    def other_favourite(self, uid):
        """Someone's most favourited set, or 0 when it is their most played one."""
        sid = self.fav_art.get(uid, (0,))[-1]
        return 0 if sid == self.art.get(uid, (0,))[-1] else sid

    def title_files(self):
        """The names of the sets the mappers and the duos show, in many files: a page needs a few names at a time."""
        files = {f'titles/{i:02x}': [] for i in range(SHARDS['titles'])}
        shown = {best[-1] for best in [*self.art.values(), *self.fav_art.values()]} | {
            best[-1] for groups in (self.duos, self.only_two, self.trios) for _, best in groups.values() if best}
        for sid in sorted(shown):
            files[shard('titles', sid)].append(self.title(sid))
        return files

    def duos_file(self):
        """[places in the ids, places again, places in MODES, how many sets, the ids, newest shared set,
        how many sets nobody else nominated in that mode, {row: the newest of those when it is another one}, trios].
        The trios are [places, places, places, places in MODES, how many sets, newest]."""
        ids = self.nominators()
        at = {uid: i for i, uid in enumerate(ids)}

        def columns(groups):
            rows = sorted(groups.items(), key=lambda g: (-g[1][0], g[0]))
            *people, modes = zip(*(key for key, _ in rows)) if rows else [()] * 4
            return ([[at[uid] for uid in column] for column in people], [MODES.index(m) for m in modes],
                    [n for _, (n, _) in rows], [best[-1] if best else 0 for _, (_, best) in rows], [key for key, _ in rows])

        (first, second, *_), modes, counts, newest, duos = columns(self.duos)
        alone = [self.only_two.get(duo, (0, ())) for duo in duos]
        people, *trios, _ = columns(self.trios)
        return [first, second, modes, counts, ids, newest, [n for n, _ in alone],
                {i: best[-1] for i, (_, best) in enumerate(alone) if best and best[-1] != newest[i]}, [*people, *trios]]

    def everyone(self):
        """{board: [(figure, person)]} with no filter on, highest first, in the order the page uses."""
        def total(uid, figures):
            extra = self.people.get(uid, {}).get('extra', {})
            return sum(self.mappers[uid][f, m] for f in figures for m in MODES) + sum(
                extra.get(EXTRA.get(f), 0) for f in figures)

        values = {'mappers': {uid: total(uid, PLAYS) for uid in self.on_board},
                  'sets': {uid: total(uid, HOSTED) for uid in self.on_board},
                  'favs': {uid: total(uid, FAVS) for uid in self.on_board},
                  'subs': {uid: self.people.get(uid, {}).get('subs', 0) for uid in self.on_board},
                  'bns': {uid: sum(modes.values()) for uid, modes in self.nominated.items()}}
        return {board: sorted(((n, uid) for uid, n in people.items() if n > 0),
                              key=lambda r: (-r[0], self.name(r[1]).lower(), r[1]))
                for board, people in values.items()}

    def top_file(self, everyone):
        """The first rows of every board, with each person's figure and place on the others."""
        places = {}
        for board, rows in everyone.items():
            place = 0
            for i, (n, uid) in enumerate(rows):
                if not i or n != rows[i - 1][0]:
                    place = i + 1
                places.setdefault(uid, {})[board] = [n, place]
        boards = {board: {'total': len(rows), 'rows': [
            {'id': uid, 'name': self.name(uid), 'art': self.cover_on(board, uid), 'on': places[uid]}
            for _, uid in rows[:TOP]]} for board, rows in everyone.items()}
        duos = sorted(self.duos.items(), key=lambda d: (-d[1][0], f'{self.name(d[0][0])} {self.name(d[0][1])}'.lower(), d[0]))
        boards['duos'] = {'total': len(duos), 'rows': [
            {'id': a, 'name1': self.name(a), 'id2': b, 'name2': self.name(b), 'mode': mode, 'v': n,
             'art': self.art_of(newest)} for (a, b, mode), (n, newest) in duos[:TOP]]}
        return boards

    def cover_on(self, board, uid):
        """The set a board is about: the newest nomination, the most favourited or the most played."""
        return self.art_of({'bns': self.nominated_art, 'favs': self.fav_art}.get(board, self.art).get(uid))

    def year_file(self, number):
        year = self.years.get(number)

        def board(key):
            """[id, name, figure per mode, cover], highest first."""
            # Favourites can be taken back, more than a year added.
            rows = [[uid, self.name(uid), [modes[m] for m in MODES], self.art_of(year['art'][key].get(uid))]
                    for uid, modes in year[key].items() if sum(modes.values()) > 0]
            return sorted(rows, key=lambda r: (-sum(r[2]), r[1].lower(), r[0]))

        return {'sets': year['sets'] if year else 0,
                **{key: board(key) if year else [] for key in YEARLY}}

    def home_file(self, year_file, year, top):
        """The few names the home page shows, so that it need not read whole boards."""
        def best_of(rows):
            return [{'id': uid, 'name': name, 'v': sum(modes), 'art': art} for uid, name, modes, art in rows[:5]]

        all_time = []
        for board in ('mappers', 'sets', 'favs', 'subs', 'bns', 'duos'):
            for best in top[board]['rows'][:1]:
                all_time.append({'board': board, 'v': best['on'][board][0] if 'on' in best else best['v'],
                                 **{k: v for k, v in best.items() if k not in ('on', 'mode')}})
        return {'year': year, 'boards': {k: best_of(year_file[k]) for k in YEARLY},
                'all_time': all_time}

    def guest_files(self):
        """What each guest made on one host's sets, for the board to leave out."""
        files = {f'guests/{i:02x}': {} for i in range(SHARDS['guests'])}
        for host, guests in self.guests.items():
            files[shard('guests', host)][host] = guests
        return files

    def people_files(self):
        """Per person, the mapsets behind the four scans of the home page (see scan.py)."""
        people, best = {}, {}       # best: {(person, scan, other person): (plays, their most played set together)}

        def lists(uid):
            return people.setdefault(uid, {'hosted': [], 'guest': [], 'nominated': [], 'best': {},
                                           'extra': self.people.get(uid, {}).get('extra', {})})

        for sid, s in self.sets.items():
            if s['status'] not in COUNTED:
                continue
            hosted, elsewhere = entry(sid, s, 'guests'), entry(sid, s, 'host')
            lists(s['host'])['hosted'].append(hosted)
            for uid, _ in hosted[3]:
                lists(uid)['guest'].append(elsewhere)
            for uid in hosted[4]:
                lists(uid)['nominated'].append(elsewhere)
            for mine, theirs, others in ('gd', 'gd_hosts', [uid for uid, _ in hosted[3]]), ('nominators', 'bn', hosted[4]):
                for uid in others if s['title'] else ():
                    for pair in (s['host'], mine, uid), (uid, theirs, s['host']):
                        best[pair] = max(best.get(pair, ()), (s['plays'], sid))
        # Only which set it is, without its plays: those change every hour, and all these files with them.
        for (uid, mode, other), (_, sid) in best.items():
            people[uid]['best'].setdefault(mode, {})[other] = sid

        files = {f'people/{i:02x}': {'people': {}, 'names': {}, 'titles': {}} for i in range(SHARDS['people'])}
        for uid, theirs in people.items():
            file = files[shard('people', uid)]
            file['people'][uid] = theirs
            for other in {uid, *(u for h in theirs['hosted'] for u in [*(g[0] for g in h[3]), *h[4]]),
                          *(s[3] for s in theirs['guest'] + theirs['nominated'])}:
                file['names'][other] = self.name(other)
            for sid in {sid for shown in theirs['best'].values() for sid in shown.values()}:
                file['titles'][sid] = self.title(sid)[1:]
        return files

    def id_files(self):
        files = {f'ids/{i:02x}': {} for i in range(SHARDS['ids'])}
        for uid, p in self.people.items():
            if p['name'] and not p['gone']:
                name = p['name'].lower()
                file = files[shard('ids', name)]
                # Two can hold a name until the one who gave it up is read again: osu! confirmed the other later.
                if name not in file or p['named'] >= self.people[file[name]]['named']:
                    file[name] = uid
        return files

    def totals(self):
        """What a person would notice if it suddenly changed."""
        public = [s for s in self.sets.values() if s['status'] in BOARDS]
        return {'mapsets': len(public), 'plays': sum(s['plays'] for s in public),
                'favourites': sum(s['favs'] for s in public), 'mappers': len(self.on_board),
                'guest credits': sum(n for c in self.mappers.values() for (f, _), n in c.items() if f == 'guestSets'),
                'nominations': sum(sum(c.values()) for c in self.nominated.values()),
                # People, not subscribers: one very followed mapper being restricted is no lost data.
                'mappers with subscribers': sum(p['subs'] > 0 for p in self.people.values()),
                **{f'mapsets of {y}': tally['sets'] for y, tally in sorted(self.years.items())}}


def build(state):
    """({file name: content}, totals)."""
    now = datetime.fromtimestamp(state['updated'], timezone.utc)
    tally, year = Tally(state), featured_year(now)
    files = {f'year/{y}': tally.year_file(y) for y in range(FIRST_YEAR, now.year + 1)}
    top = tally.top_file(tally.everyone())
    files |= {'mappers': tally.mappers_file(), 'nominators': tally.nominators_file(), 'duos': tally.duos_file(),
              'top': top,
              'home': tally.home_file(files[f'year/{year}'], year, top)}
    return files | tally.title_files() | tally.guest_files() | tally.people_files() | tally.id_files(), tally.totals()
