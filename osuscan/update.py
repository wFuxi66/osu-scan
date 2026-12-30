"""The hourly update: asks osu! what changed, re-reads a small slice of the rest, remembers it all.

There is no separate full scan. Something never read is always due, so an empty state makes the
same steps read everything, over as many runs as it takes.
"""
import time
from calendar import timegm

from . import guild
from .history import totals
from .holdings import holdings
from .osu import IDS_PER_CALL, NotFound, Unreadable
from .rules import BOARDS, COUNTED, NOMINATED, owners_of, record, tells_name
from .state import person

DAY = 86400
# How old a figure may get, in days, a little under what was promised so that a late run fits.
TOP_PROFILES_EVERY = 1.95   # subscribers of the most followed
PROFILES_EVERY = 29.5       # everyone else's, and whether a hidden account came back
NAMES_EVERY = 6.8
NOMINATORS_EVERY = 29.5     # full nomination lists
HIDDEN_EVERY = 29.5         # maps taken down: still ranked, but no search shows them

TOP_PROFILES = 1000
MIXED_PER_RUN = 2           # until all sets of several modes were read once, which takes weeks
DAY_WAITS = 22 * 3600       # how long a new day waits for pages osu! could not show: old totals are a day off
MISSING_TOLERATED = 25      # maps osu! counts and we lack before a first read is not trusted
MISSING_PER_PAGE = 10       # more than this gone from one page is a broken search, unless their own pages explain it
FAILURES_TOLERATED = 5      # in a row, before the run stops asking
VANISHED_TOLERATED = 25     # people and maps gone in one run; more is osu! in trouble, or the next run's turn
SAVE_EVERY = 300            # seconds, so that a killed run loses little

# What osu! announces and the boards care about.
EVENTS = ['qualify', 'disqualify', 'rank', 'love', 'remove_from_loved', 'beatmap_owner_change']
NEW_TO_US = ('qualify', 'rank', 'love')
EVENT_PAGES = 200           # osu! answers page 200 again for every page after it
EVENTS_REMEMBERED = 500

PROFILE_COUNTS = {'ranked': 'ranked_beatmapset_count', 'loved': 'loved_beatmapset_count',
                  'guest': 'guest_beatmapset_count', 'nominated': 'nominated_beatmapset_count'}


class GiveUp(Exception):
    pass


class Update:
    def __init__(self, state, osu, save=lambda: None):
        self.state, self.osu, self.save_state = state, osu, save
        self.saved = time.monotonic()
        self.sets, self.people = state['sets'], state['people']
        self.now = int(time.time())
        self.failures = self.vanished = 0
        self.queue = dict.fromkeys(state['check'])      # a set that keeps its order
        self.broken = set()     # mapsets osu! could not show in this run
        self.refused = False    # whether a page of the search missed too many maps in this run
        self.profiles = {}      # {person: the counts on the profile read in this run}
        self.doubts = {}        # {person: the mapsets that may explain a different count}
        self.explained = {}     # {person: the differences whose mapsets were compared in this run}
        self.held = {}          # who has which mapsets, once all of those were read
        self.agreed = self.compared = 0
        # What an earlier version already knew (see seed.py): saves asking osu! again.
        self.seed = state.get('seed') or {'sets': {}, 'counts': {}}

    def run(self):
        """Every step, or as many as osu! and the clock allow. What was read is kept either way."""
        steps = [self.read_guild, self.read_events, self.recheck_hidden, self.check,
                 self.read_pages, self.read_qualified, self.compare_totals, self.read_authors,
                 self.read_nominators, self.find_gaps, self.check, self.read_authors, self.meet_people,
                 self.read_names, self.read_profiles, self.look_into_differences]
        try:
            for step in steps:
                self.attempt(step)
            if self.osu.answers and self.state['pages'][-1][2] >= self.now:     # the search too
                self.state['done']['everything'] = self.now
        except GiveUp as e:
            print(f'Stopped early, the next run goes on from here: {e}', flush=True)
        self.new_day()
        self.settle()
        self.state['updated'] = self.now
        self.save()

    def midnight(self):
        return self.now - self.now % DAY

    def new_day(self):
        """Once every map was read since midnight UTC: the totals of the day are known, and those a year starts from."""
        late = sum(p[2] < self.midnight() for p in self.state['pages'])
        # An unfinished first read would take what it finds next for new plays.
        if not self.state['complete'] or late and self.now - self.midnight() < DAY_WAITS:
            return
        year = time.gmtime(self.now).tm_year
        if year not in self.state['starts']:
            # Late is better than never: without it, the year before would go on growing.
            began = timegm((year, 1, 1, 0, 0, 0))
            off = max(abs(p[2] - began) for p in self.state['pages']) / DAY
            print(f"{'::warning::' if off > 2 else ''}{year} starts from totals read up to {off:.1f} days from 1 January.", flush=True)
            # What ranks later, qualified sets included, brings all of its plays to the new year.
            self.state['starts'][year] = totals({sid: s for sid, s in self.sets.items()
                                                 if s['status'] in BOARDS and s['ranked'] < str(year)})
        if self.state['done'].get('day', 0) < self.midnight():
            self.state['done']['day'] = self.midnight()
            if late:
                print(f'::warning::The totals of today are older for {late} pages of maps.', flush=True)

    def save(self):
        self.state['check'] = list(self.queue)
        self.save_state()
        self.saved = time.monotonic()

    # ---- How much to read ----

    def due(self, items, last_read, days, per_call=1):
        """Whatever was never read, then the oldest: as many as it takes to get round in `days`.

        Counted from the last run, so one that comes late or after skipped ones reads more.
        """
        never, rest = [], []
        for item in items:
            (rest if last_read(item) else never).append(item)
        share = len(rest) / per_call / (days * DAY)
        since = self.state['updated'] or self.now
        count = (int(self.now * share) - int(since * share)) * per_call
        late = sum(self.now - last_read(item) > days * DAY for item in rest)
        return never + sorted(rest, key=last_read)[:max(count, late)]

    def daily(self, chore):
        return self.now - self.state['done'].get(chore, 0) > 0.9 * DAY

    def attempt(self, read, *args):
        """One read that may fail without ending the run. True when it was made."""
        if time.monotonic() - self.saved > SAVE_EVERY:
            print(f'{len(self.sets)} maps known, {sum(self.osu.requests.values())} requests so far.', flush=True)
            self.save()
        answers = self.osu.answers
        try:
            read(*args)
        except (Unreadable, NotFound) as e:     # a read that expects "not found" handles it itself
            print(f'Not read: {e}', flush=True)
            self.failures += 1
            if self.failures >= FAILURES_TOLERATED:
                try:
                    self.osu.events(EVENTS, 1)      # a few broken pages must not stop every update
                except (Unreadable, NotFound):
                    raise GiveUp('osu! stopped answering, or the time is up') from None
                self.failures = 0
                self.osu.pauses = (0, 1)        # one part of osu! is broken: no more long waits for it
            return False
        if self.osu.answers > answers:      # a step that had nothing to read proves nothing
            self.failures = 0
        return True

    def count_vanished(self):
        self.vanished += 1
        if self.state['complete'] and self.vanished > VANISHED_TOLERATED:
            raise GiveUp('too many people and maps are gone at once')

    # ---- What changed ----

    def read_events(self):
        """osu! announces rankings, owner changes and the like, but not what was taken down,
        deleted or renamed: the pages, profiles and names below find those."""
        handled = set(self.state['events'])
        fresh = {}
        for page in range(1, EVENT_PAGES + 1):
            events = self.osu.events(EVENTS, page)
            new = {e['id']: e for e in events if e['id'] not in handled}
            fresh.update(new)
            # The very first run reads everything anyway, and only needs a place to start from.
            if len(new) < len(events) or not events or not handled:
                break
        for event in fresh.values() if handled else ():
            sid = (event.get('beatmapset') or {}).get('id')     # none for a deleted mapset
            if sid and (sid in self.sets or event['type'] in NEW_TO_US):
                self.look_at(sid)
        # Several, because an older event can turn up after a newer one.
        self.state['events'] = sorted(handled | fresh.keys())[-EVENTS_REMEMBERED:]

    def look_at(self, sid):
        self.queue[sid] = None

    def check(self):
        for sid in [sid for sid in self.queue if sid not in self.broken]:
            if self.attempt(self.read_mapset, sid):
                del self.queue[sid]
            else:
                self.broken.add(sid)

    def read_mapset(self, sid):
        """The mapset's own page has the last word on whether it counts, and for whom."""
        known = self.sets.get(sid)
        try:
            answer = self.osu.mapset(sid)
        except NotFound:
            if known:
                self.count_vanished()
            answer = {'status': None}
        if answer['status'] not in COUNTED:
            self.sets.pop(sid, None)
            return
        for user in answer.get('related_users') or []:
            self.learn_name(user)
        self.sets[sid] = record(answer, known)
        taken_down = (answer.get('availability') or {}).get('more_information')
        if answer['status'] in BOARDS and (known is None or 'hidden' in known or taken_down):
            # Hidden from the search until a search page shows it.
            self.sets[sid]['hidden'] = self.now

    def recheck_hidden(self):
        hidden = [sid for sid, s in self.sets.items() if 'hidden' in s]
        for sid in self.due(hidden, lambda sid: self.sets[sid]['hidden'], HIDDEN_EVERY):
            self.look_at(sid)

    # ---- Plays and favourites: the search, 50 maps at a time ----

    def read_pages(self):
        pages = self.state['pages']
        # All of them in the first run of a day: half an hour, so that a day's totals are of one moment.
        # Those that failed for days come last, so that they never keep the others waiting.
        picked = sorted((p for p in pages if p[2] < self.midnight()), key=lambda p: -p[2])
        if pages[-1] not in picked:
            picked.append(pages[-1])        # new maps land at the end
        shown = sorted((s['ranked'], sid) for sid, s in self.sets.items()
                       if s['status'] in BOARDS and 'hidden' not in s)
        failed = 0
        for page in picked:         # grows while the end is not reached
            failed = 0 if self.attempt(self.read_page, page, shown, picked) else failed + 1
            if failed == FAILURES_TOLERATED:
                print('The search is down, the next run reads the other pages.', flush=True)
                break

    def read_page(self, page, shown, picked):
        pages = self.state['pages']
        index = next(i for i, p in enumerate(pages) if p is page)
        ends = pages[index + 1][1] if index + 1 < len(pages) else None
        answer = self.osu.search(page[0])
        # For a moment the search still lists what just lost its rank.
        found = {s['id']: s for s in answer['beatmapsets'] if s['status'] in BOARDS}
        reached = None
        if answer.get('cursor_string'):
            reached = max([[s['ranked_date'], s['id']] for s in found.values()], default=page[1])

        limits = [end for end in (ends, reached) if end is not None]
        until = min(limits) if limits else None
        missing = [sid for date, sid in shown
                   if [date, sid] > page[1] and (until is None or [date, sid] <= until)
                   and sid not in found and sid in self.sets and self.sets[sid]['ranked'] == date]
        if len(missing) > MISSING_PER_PAGE:
            if not self.refused:        # one page a run: a broken search would ask for thousands
                self.refused = True
                for sid in missing[:MISSING_PER_PAGE]:      # those taken down are not missed next time
                    self.look_at(sid)
            raise Unreadable(f'map pages: {len(missing)} maps are missing from one page')

        for sid, answered in found.items():
            known = self.sets.get(sid)
            if known and known['status'] != answered['status']:
                self.look_at(sid)
            self.sets[sid] = record(answered, known or self.seed['sets'].get(sid))
        for sid in missing:
            self.sets[sid]['hidden'] = 0
            self.look_at(sid)

        page[2] = int(time.time())
        if reached and (ends is None or reached < ends):
            # The end of the search moved on, or more maps than fit now stand in this slice.
            rest = [answer['cursor_string'], reached, 0, 0]
            pages.insert(index + 1, rest)
            picked.append(rest)

    def read_qualified(self):
        """Once a day, in case an event was missed. Qualified maps have a search of their own."""
        if not self.daily('qualified'):
            return
        found, cursor = {}, None
        while True:
            answer = self.osu.search(cursor, 'qualified', 'qualified pages')
            found.update((s['id'], s['status']) for s in answer['beatmapsets'])
            cursor = answer.get('cursor_string')
            if not cursor:
                break
        ours = {sid: s['status'] for sid, s in self.sets.items() if s['status'] == 'qualified'}
        for sid, _ in found.items() ^ ours.items():
            self.look_at(sid)
        self.state['done']['qualified'] = self.now

    def compare_totals(self):
        """Whether the search has more maps than we do. A first read is not over until it agrees."""
        if not self.daily('totals'):
            return
        counts = [self.osu.total(status) for status in ('ranked', 'loved')]
        if None in counts:
            print('::warning::osu! did not say how many maps it has, so nothing checks that we have them all.', flush=True)
            self.state['done']['totals'] = self.now
            return
        theirs = sum(counts)
        ours = sum(s['status'] in BOARDS and 'hidden' not in s for s in self.sets.values())
        print(f'osu! lists {theirs} ranked and loved maps, we have {ours}.', flush=True)
        if theirs - ours > MISSING_TOLERATED:
            print(f'::warning::{theirs - ours} maps are missing here.', flush=True)
            if not self.state['complete']:
                return
        self.state['done']['totals'] = self.now

    # ---- Who made it, who nominated it ----

    def learn_name(self, user):
        """Free of charge: many answers name the people they mention."""
        if tells_name(user, self.people.get(user.get('id'), {}).get('name')):
            self.people.setdefault(user['id'], person()).update(name=user['username'], named=self.now)

    def read_authors(self):
        """Listings give one author per difficulty. This finds the others, 50 difficulties a time."""
        where = {m.id: sid for sid, s in self.sets.items() for m in s['maps'] if m.owners is None}
        ids = list(where)
        for i in range(0, len(ids), IDS_PER_CALL):
            self.attempt(self.read_author_batch, ids[i:i + IDS_PER_CALL], where)

    def read_author_batch(self, ids, where):
        owners = {}
        for b in self.osu.beatmaps(ids):
            owners[b['id']] = owners_of(b)
            for user in b.get('owners') or []:
                self.learn_name(user)
        for sid in {where[i] for i in ids}:
            bset = self.sets[sid]
            bset['maps'] = [m._replace(owners=owners[m.id]) if m.owners is None and owners.get(m.id) is not None
                            else m for m in bset['maps']]
        for i in ids:
            if owners.get(i) is None:
                self.look_at(where[i])

    def read_guild(self):
        """Mapper's Guild knows which modes a nominator works in, and it is not osu!'s time."""
        if not self.daily('guild'):
            return
        nominators = guild.nominators()
        if nominators is None:
            return
        for uid, name, modes in nominators:
            known = self.people.setdefault(uid, person(name))
            known['modes'] = modes or known['modes']
        self.state['nominators'] = sorted(set(self.state['nominators']) | {uid for uid, _, _ in nominators})
        self.state['done']['guild'] = self.now

    def read_nominators(self):
        nominated = {}
        for sid, s in self.sets.items():
            for uid in s['noms'] if s['status'] in NOMINATED else ():
                nominated.setdefault(uid, set()).add(sid)
        everyone = [uid for uid in nominated.keys() | self.state['nominators']
                    if uid in self.people and not (self.people[uid]['gone'] and self.people[uid]['listed'])]
        for uid in self.due(everyone, lambda uid: self.people[uid]['listed'], NOMINATORS_EVERY):
            self.attempt(self.read_nominations, uid, nominated.get(uid, set()))

    def read_nominations(self, uid, ours):
        try:
            theirs = self.osu.whole_listing(uid, 'nominated')
        except NotFound:        # no public list: the pages of the sets still name them
            self.people[uid]['listed'] = self.now
            return
        for sid, answered in theirs.items():
            known = self.sets.get(sid)
            if known and not known['noms_sure'] and answered['status'] in NOMINATED:
                known['noms'].setdefault(uid, '')
            elif sid not in ours and answered['status'] in NOMINATED:
                self.look_at(sid)
        for sid in ours - theirs.keys():
            self.look_at(sid)
        self.people[uid]['listed'] = self.now

    def find_gaps(self):
        """Two people nominate a set. Where our lists name fewer, only its own page can tell."""
        unread = sum(not self.people[uid]['listed'] for uid in self.state['nominators'] if uid in self.people)
        if unread > FAILURES_TOLERATED:
            return      # their lists come first, and answer most of it for less; a few can be broken for good
        for sid in self.seed['sets'].keys() - self.sets.keys():     # taken down, or gone by now
            self.look_at(sid)
        self.seed['sets'].clear()
        unsure = {sid: s for sid, s in self.sets.items() if s['status'] in NOMINATED and not s['noms_sure']}
        for sid, s in unsure.items():
            if len(s['noms']) < s.get('noms_least', 2):
                self.look_at(sid)
        # A set of several modes has more nominators, each for some of them, and no list says which.
        mixed = [sid for sid, s in unsure.items() if len({m.mode for m in s['maps']}) > 1]
        for sid in sorted(mixed, key=lambda sid: -self.sets[sid]['plays'])[:MIXED_PER_RUN]:
            self.look_at(sid)

    # ---- People ----

    def meet_people(self):
        """Everyone credited with something, and nobody else."""
        self.held = holdings(self.sets)
        for uid in self.held.keys() - self.people.keys():
            self.people[uid] = person()
        for uid in self.people.keys() - self.held.keys() - set(self.state['nominators']):
            del self.people[uid]
        for s in self.sets.values():        # the name they had when it ranked, until read
            if s['host'] in self.people and not self.people[s['host']]['name']:
                self.people[s['host']]['name'] = s['creator']

    def read_profiles(self):
        ranks = sorted((uid for uid in self.held if not self.people[uid]['gone']),
                       key=lambda uid: -self.people[uid]['subs'])
        # Someone we count differently from osu! is watched as closely as the most followed.
        closely = {*ranks[:TOP_PROFILES], *(uid for uid in ranks if self.people[uid]['extra']),
                   # osu! may have been wrong: asked again soon after they went.
                   *(uid for uid in self.held if self.now - self.people[uid]['gone'] < 3 * DAY)}
        others = [uid for uid in self.held if uid not in closely]
        read_at = lambda uid: self.people[uid]['read']
        due = self.due(list(closely), read_at, TOP_PROFILES_EVERY) + self.due(others, read_at, PROFILES_EVERY)
        for uid in due:
            self.attempt(self.read_profile, uid)

    def read_profile(self, uid):
        known = self.people[uid]
        try:
            answer = self.osu.profile(uid)
        except NotFound:
            if known['read'] and not known['gone']:
                self.count_vanished()
            # What osu! last said about them only gets older; the name stays.
            known.update(gone=known['gone'] or self.now, read=self.now, extra={}, subs=0)
            theirs = [sid for sids in self.held.get(uid, {}).values() for sid in sids]
            if not known['name'] and theirs:
                self.look_at(theirs[0])     # its page still names them
            return
        counts = {kind: answer.get(field) for kind, field in {**PROFILE_COUNTS, 'subs': 'mapping_follower_count'}.items()}
        if None in counts.values():
            raise Unreadable('profiles: a counter is missing')      # not the same as 0
        known.update(name=answer['username'], named=self.now, read=self.now, gone=False, subs=counts.pop('subs'))
        self.profiles[uid] = counts

    def differences(self):
        """{person: {kind: how many more their profile counts}} for the profiles of this run."""
        return {uid: {kind: more for kind in counts if (more := counts[kind] - len(self.held[uid][kind]))}
                for uid, counts in self.profiles.items() if uid in self.held and uid in self.people}

    def look_into_differences(self):
        """Compare the mapsets one by one where a profile counts more or fewer than we do."""
        self.profiles = self.seed['counts'] | self.profiles
        self.seed['counts'] = {}
        for uid, kinds in self.differences().items():
            for kind, more in kinds.items():
                if (self.people[uid]['extra'].get(kind) != more     # else looked at before, for nothing
                        and not self.attempt(self.compare_listing, uid, kind, set(self.held[uid][kind]))):
                    self.doubts.setdefault(uid, set()).add(None)
            self.explained[uid] = kinds
        if self.queue:
            try:
                self.check()
            finally:        # also when the run is cut there: some may have been found
                self.held = holdings(self.sets)

    def compare_listing(self, uid, kind, ours):
        for sid in ours ^ self.osu.whole_listing(uid, kind).keys():
            self.doubts.setdefault(uid, set()).add(sid)
            self.look_at(sid)

    def read_names(self):
        active = [uid for uid, p in self.people.items() if not p['gone']]
        due = self.due(active, lambda uid: self.people[uid]['named'], NAMES_EVERY, IDS_PER_CALL)
        for i in range(0, len(due), IDS_PER_CALL):
            self.attempt(self.read_name_batch, due[i:i + IDS_PER_CALL])

    def read_name_batch(self, uids):
        names = self.osu.names(uids)
        for uid in uids:
            if uid in names:
                self.people[uid].update(name=names[uid], named=self.now)
            else:       # osu! leaves some living accounts out as well: the profile decides
                self.attempt(self.read_profile, uid)

    # ---- The end ----

    def settle(self):
        """Keep what a profile counts beyond what could be found, and say whether all was read."""
        differences = self.differences()
        for uid, extra in differences.items():
            looked_at = self.explained.get(uid, {}).items() | self.people[uid]['extra'].items()
            if extra.items() - looked_at or any(sid is None or sid in self.queue for sid in self.doubts.get(uid, ())):
                self.people[uid]['read'] = 1        # long ago: compared again on the next run
            else:
                self.people[uid]['extra'] = extra
        self.compared, self.agreed = len(differences), sum(not d for d in differences.values())
        if differences:
            print(f'{self.agreed} of the {self.compared} profiles read agree with our counts.', flush=True)
        if all(m.owners is not None for s in self.sets.values() for m in s['maps']):
            self.state['done']['authors'] = self.now
        if not self.state['complete']:
            left = self.unread()
            self.state['complete'] = not any(left.values())
            if self.state['complete']:
                self.state.pop('seed', None)
            print('Everything was read once.' if self.state['complete'] else 'Still to read: ' + ', '.join(
                f'{n} {what}' for what, n in left.items() if n), flush=True)

    def unread(self):
        people = [self.people.get(uid, person()) for uid in holdings(self.sets)]
        # A few pages can be broken for good.
        few = lambda n: n if n > FAILURES_TOLERATED else 0
        return {
            'pages of maps': sum(not p[2] for p in self.state['pages']),
            'chores': sum(self.daily(chore) for chore in ('totals', 'qualified', 'guild')),
            'difficulties without all authors': sum(m.owners is None for s in self.sets.values() for m in s['maps']),
            'maps to look at': few(len(self.queue)),
            'nominators': few(sum(not self.people[uid]['listed'] for uid in self.state['nominators'])),
            'profiles': few(sum(not p['read'] for p in people)),
            'names': few(sum(not p['named'] and not p['gone'] for p in people)),
        }
