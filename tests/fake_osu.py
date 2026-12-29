"""An in-memory osu!, Mapper's Guild and Firebase behind `requests`, on a clock nothing waits for.

    world = World(seed=1)                    # about 600 sets and 150 users, always the same ones
    with world.installed():                  # requests, time and datetime now talk to the world
        ...run a scan...
    world.advance(24)                        # a day of plays, ranks, renames, takedowns...
    world.counts                             # requests by kind

What it answers comes from osu!'s source (github.com/ppy/osu-web), not from what our code hopes for.
Left out: the 60 s cache osu! keeps on search results, and every search filter not listed in _search.
"""
import base64
import bisect
import contextlib
import datetime as dt
import functools
import gzip
import itertools
import json
import os
import random
import re
import sys
import threading
import time
from collections import Counter, defaultdict
from types import SimpleNamespace
from urllib.parse import parse_qsl, unquote, urlsplit

import requests

datetime, UTC, DAY = dt.datetime, dt.timezone.utc, 86400
REAL_MONOTONIC = time.monotonic
STATES = {'graveyard': -2, 'wip': -1, 'pending': 0, 'ranked': 1, 'approved': 2, 'qualified': 3, 'loved': 4}
MODES = ('osu', 'taiko', 'fruits', 'mania')
BOARD = ('ranked', 'approved', 'loved')
NOMINATED = ('ranked', 'approved', 'qualified')
LISTINGS = {'ranked': NOMINATED, 'loved': ('loved',), 'pending': ('pending', 'wip'), 'graveyard': ('graveyard',),
            'ranked_and_approved': NOMINATED, 'unranked': ('pending', 'wip')}
EVENTS = {'nominate', 'qualify', 'rank', 'love', 'nomination_reset', 'nomination_reset_received', 'disqualify',
          'remove_from_loved', 'kudosu_gain', 'kudosu_lost', 'genre_edit', 'language_edit', 'nsfw_toggle', 'offset_edit',
          'tags_edit', 'issue_resolve', 'issue_reopen', 'beatmap_owner_change', 'discussion_lock', 'discussion_unlock'}
TOTAL_CAP = 10_000
SORTS = {'ranked': 'approved_date', 'plays': 'play_count', 'favourites': 'favourite_count', 'updated': 'last_update'}
WORDS = ('Blue Night Glass Star Rain Echo Last Red Silent Paper Moon Sea Hollow Winter Neon Dream Iron Lost '
         'Summer Ghost Velvet Zero Sky Crystal').split()
SYLLABLES = 'ka ri mo no shi ta ne lu xe vo da mi ro ze pa qu el an ty so'.split()


@functools.lru_cache(1 << 18)
def iso(t):
    return None if t is None else datetime.fromtimestamp(t, UTC).strftime('%Y-%m-%dT%H:%M:%SZ')


class User:
    __slots__ = ('id', 'name', 'past', 'subs', 'restricted', 'deleted', 'type', 'bn', 'alumni', 'modes')

    def __init__(self, uid, name, subs):
        self.id, self.name, self.subs = uid, name, subs
        self.past = []              # [(old name, when it stopped being theirs)]
        self.restricted = self.deleted = self.alumni = False
        self.type = 0               # 2 or 3: on the site, but never in the bulk answer
        self.bn = None              # 'current' and 'former' are on Mapper's Guild, 'unlisted' is nowhere
        self.modes = []

    @property
    def visible(self):
        return not (self.restricted or self.deleted)


class Map:
    __slots__ = ('id', 'set', 'mode', 'owners', 'plays', 'status', 'version')

    def __init__(self, mid, sid, mode, owners, plays, status, version):
        self.id, self.set, self.mode, self.owners = mid, sid, mode, owners
        self.plays, self.status, self.version = plays, status, version


class Set:
    __slots__ = ('id', 'host', 'creator', 'title', 'artist', 'status', 'ranked', 'queued', 'waited', 'updated', 'favs',
                 'nsfw', 'noms', 'nom_count', 'eligible', 'dq', 'taken', 'deleted', 'maps', 'plays', 'indexed_plays')

    def __init__(self, sid, host, creator, status, maps):
        self.id, self.host, self.creator, self.status, self.maps = sid, host, creator, status, maps
        self.ranked = self.queued = self.updated = self.eligible = self.dq = None
        self.noms, self.nom_count, self.waited, self.favs = [], 0, 0, 0       # noms: [user id, rulesets or None]
        self.nsfw = self.taken = self.deleted = False
        self.plays = self.indexed_plays = sum(m.plays for m in maps)


class Reply(requests.Response):
    """A real Response whose JSON is only written out if somebody asks for the bytes."""
    _content = property(lambda self: self._bytes(), lambda self, value: None)

    def __init__(self, status, data, headers, url):
        super().__init__()
        self._data, self._content_consumed = data, True
        self.status_code, self.url, self.encoding, self.reason = status, url, 'utf-8', requests.status_codes._codes.get(
            status, ('',))[0]
        self.headers.update(headers)

    @functools.cache
    def _bytes(self):
        return self._data if isinstance(self._data, bytes) else json.dumps(self._data).encode()

    def json(self, **kwargs):
        return super().json(**kwargs) if isinstance(self._data, bytes) else self._data


class World:
    _monotonic_end = REAL_MONOTONIC()       # a rate limiter kept by a module outlives the world it was used in

    def __init__(self, seed=1, users=150, sets=600, start=datetime(2026, 12, 28, tzinfo=UTC)):
        self.rng = random.Random(seed)
        self._t = start.timestamp()
        self._lock = threading.RLock()
        self.users, self.sets, self.maps, self.names = {}, {}, {}, {}
        self.hosted, self.owned, self.nominated = defaultdict(set), defaultdict(set), defaultdict(set)
        self.by_status = defaultdict(set)
        self.events = []                    # (type, set id, user id, comment, time, discussion id); its id is its place
        self.log, self.counts, self.statuses, self.unknown = [], Counter(), Counter(), []
        self.latency = 0.3                  # seconds a request takes
        self.shuffle_ties = False           # listings have no tie-break: True lets equal dates swap between pages
        self.firebase = Firebase('https://fake.firebaseio.test', 'secret')
        self._fail = self._offset = None
        self._tokens, self._buckets, self._sorted, self._last = {}, {}, {}, 0
        self._map_ids, self._disc_ids = itertools.count(100_001), itertools.count(5001)
        self._build(users, sets)

    # ---- Clock ----

    @property
    def now(self):
        return datetime.fromtimestamp(self._t, UTC)

    def sleep(self, seconds):
        until = self._t + seconds
        with self._lock:                    # threads asleep together wake together, not one after the other
            self._t = max(self._t, until)

    @contextlib.contextmanager
    def installed(self):
        """Send every request here and read the time from this world, in every project module loaded."""
        world, self._offset = self, max(World._monotonic_end, REAL_MONOTONIC()) - self._t

        class Meta(type):
            __instancecheck__ = lambda cls, value: isinstance(value, datetime)

        class Virtual(datetime, metaclass=Meta):
            __new__ = lambda cls, *a, **k: datetime(*a, **k)
            now = staticmethod(lambda tz=None: datetime.fromtimestamp(world._t, tz))
            today = staticmethod(lambda: datetime.fromtimestamp(world._t))
            utcnow = staticmethod(lambda: datetime.fromtimestamp(world._t, UTC).replace(tzinfo=None))

        def request(session, method, url, params=None, data=None, headers=None, json=None, **_):
            return world.handle(method, url, params, {**session.headers, **(headers or {})}, data, json)

        def send(session, ready, **_):
            return world.handle(ready.method, ready.url, None, ready.headers, ready.body)

        # The datetime module itself stays as it is: pickle looks its classes up there.
        clock = {time.sleep: self.sleep, time.time: lambda: world._t, time.monotonic: lambda: world._t + world._offset,
                 datetime: Virtual, dt: SimpleNamespace(**{**vars(dt), 'datetime': Virtual})}
        swaps = [(requests.Session, 'request', request), (requests.Session, 'send', send)]
        swaps += [(time, name, clock[getattr(time, name)]) for name in ('sleep', 'time', 'monotonic')]
        library = os.path.dirname(os.__file__)
        for module in list(sys.modules.values()):
            path = getattr(module, '__file__', None) or library
            if path.startswith(library) or 'site-packages' in path or module.__name__ == __name__:
                continue
            for name, value in vars(module).items():    # `from datetime import datetime`, `from time import sleep`
                if isinstance(value, (type, type(time.time), type(dt))) and value in clock:
                    swaps.append((module, name, clock[value]))
        saved = [(owner, name, getattr(owner, name)) for owner, name, _ in swaps]
        for owner, name, value in swaps:
            setattr(owner, name, value)
        try:
            yield self
        finally:
            World._monotonic_end = self._t + self._offset
            for owner, name, value in saved:
                setattr(owner, name, value)
        if self.unknown:
            raise AssertionError(f'requests to hosts outside this world: {self.unknown}')

    # ---- HTTP ----

    def fail(self, decide):
        """`decide(request)` runs before each one: None lets it through, anything else breaks it.

        A status or (status, Retry-After); 'timeout' or 'reset' before it lands; 'late': it lands, then times out;
        'partial': a search that ran out of time (few sets, no cursor, no error); 'error': one that broke.
        It may also change the world, or raise to kill the caller. The request has kind, method, host, path, params,
        ids, body, headers and n (how many came before it).
        """
        self._fail = decide

    def token(self):
        name = f'token-{len(self._tokens)}'
        self._tokens[name] = self._t + DAY
        return name

    def handle(self, method, url, params=None, headers=None, body=None, json_body=None):
        parts = urlsplit(url)
        query = parse_qsl(parts.query, keep_blank_values=True)
        for key, value in params.items() if hasattr(params, 'items') else params or ():
            query += [(key, str(v)) for v in (value if isinstance(value, (list, tuple, set)) else [value]) if v is not None]
        method, target = method.upper(), parts.netloc + parts.path
        if parts.netloc == urlsplit(self.firebase.url).netloc:
            kind, answer, args = f'firebase {method.lower()}', self.firebase.answer, ()
        else:
            for route, kind, name in ROUTES:
                if found := route.fullmatch(target):
                    answer, args = getattr(self, name), found.groups()
                    break
            else:
                if parts.netloc not in ('osu.ppy.sh', 'bn.mappersguild.com'):
                    self.unknown.append(url)
                    raise AssertionError(f'no such host in this world: {url}')
                kind, answer, args = 'other', lambda request: (404, {'error': None}), ()
        api = target.startswith('osu.ppy.sh/api/')
        with self._lock:
            request = SimpleNamespace(
                kind=kind, method=method, url=url, host=parts.netloc, path=parts.path, params=dict(query), query=query,
                ids=[int(v) for k, v in query if k == 'ids[]' and v.isdigit()], headers=headers or {}, cost=1,
                body=body, json=json_body, n=len(self.log))
            request.fault = fault = self._fail(request) if self._fail else None
            self.sleep(self.latency)
            limits, bearer = {}, (headers or {}).get('Authorization', '')[7:]
            bucket = self._buckets.setdefault(bearer, [0, 0])          # [cost so far, end of the minute]
            if self._t >= bucket[1]:
                bucket[:] = [0, self._t + 60]
            if fault in ('timeout', 'reset'):
                status, data = fault, None
            elif isinstance(fault, (int, tuple)):
                status, wait = fault if isinstance(fault, tuple) else (fault, 60)
                data, limits = {'error': 'injected'}, {'Retry-After': str(wait)} if status == 429 else {}
            elif api and self._tokens.get(bearer, 0) <= self._t:
                status, data = 401, {'authentication': 'basic'}
            elif api and bucket[0] >= 1200:
                status, data, request.cost = 429, {'error': 'Too Many Attempts.'}, 0
                limits = {'Retry-After': str(int(bucket[1] - self._t) + 1)}
            else:
                status, data = answer(request, *args)
                if api:
                    bucket[0] += request.cost
                    limits = {'X-RateLimit-Limit': '1200', 'X-RateLimit-Remaining': str(max(0, 1200 - bucket[0]))}
            status = 'timeout' if fault == 'late' else status
            self.log.append((self.now, kind, request.cost if api else 0))
            self.counts[kind] += 1
            self.statuses[kind, status] += 1
        if status == 'timeout':
            raise requests.exceptions.ReadTimeout(f'{url}: read timed out')
        if status == 'reset':
            raise requests.exceptions.ConnectionError(f'{url}: connection reset')
        return Reply(status, data, limits, url)

    def _token(self, request):
        sent = request.body if isinstance(request.body, dict) else dict(parse_qsl(request.body or ''))
        if not (sent.get('client_id') and sent.get('client_secret')):
            return 401, {'error': 'invalid_client'}
        return 200, {'token_type': 'Bearer', 'expires_in': DAY, 'access_token': self.token()}

    def _search(self, request):
        """/beatmapsets/search. The index holds what each set looked like when it was last saved."""
        params = request.params
        if unknown := set(params) - {'s', 'sort', 'nsfw', 'cursor_string', 'page'}:
            raise NotImplementedError(f'search parameters this world does not know: {unknown}')
        status = params.get('s') if params.get('s') in {*STATES, 'any'} - {'approved'} else None
        field, _, order = params.get('sort', '').partition('_')
        if field in ('artist', 'creator', 'difficulty', 'nominations', 'rating', 'relevance', 'title'):
            raise NotImplementedError(f'sort={field}')
        field = field if field in SORTS else 'updated' if status in ('pending', 'wip', 'graveyard') else 'ranked'
        sign = 1 if order == 'asc' else -1
        fields = ['queued_at'] * (status == 'qualified' and field == 'ranked') + [SORTS[field], 'id']
        rows = self._rows(status, params.get('nsfw') in ('1', 'on', 'true'), field, sign)
        # Measured in the scan logs: only the total of a single status, without a sort order, goes past 10,000.
        total, at = len(rows) if status and 'sort' not in params else min(len(rows), TOTAL_CAP), 50 * (max(1, int(params.get('page') or 1)) - 1)
        with contextlib.suppress(ValueError):
            text = params.get('cursor_string', '')
            cursor = json.loads(base64.urlsafe_b64decode(text + '=' * (-len(text) % 4)))
            if isinstance(cursor, dict):
                if any(cursor.get(f) is None for f in fields):
                    return 422, {'error': 'Cursor parameters do not match sort parameters.'}
                at = bisect.bisect_right(rows, tuple(sign * float(cursor[f]) for f in fields))
        page = rows[at:at + 50][:3 if request.fault == 'partial' else 50] if request.fault != 'error' else []
        cursor = text = None
        if len(page) == 50 and len(page) < total:       # osu! only knows "the page was full"
            cursor = {f: sign * v for f, v in zip(fields, page[-1])}
            text = base64.urlsafe_b64encode(json.dumps(cursor, separators=(',', ':')).encode()).decode().rstrip('=')
        broken = 'There was an error while searching.' if request.fault == 'error' else None
        return 500 if broken else 200, {
            'beatmapsets': [self._set(self.sets[sign * row[-1]]) for row in page],
            'search': {'sort': f'{field}_{"asc" if sign > 0 else "desc"}'}, 'recommended_difficulty': None,
            'error': broken, 'total': 0 if broken else total, 'cursor': cursor, 'cursor_string': text}

    def _rows(self, status, nsfw, field, sign):
        """Every set the search lists in this order, as sort keys that end in the set id."""
        key = (status, nsfw, field, sign)
        if key not in self._sorted:
            wanted = {None: BOARD, 'ranked': ('ranked', 'approved'), 'any': tuple(STATES)}.get(status, (status,))
            value = {'ranked': lambda s: (s.ranked or 0) * 1000, 'plays': lambda s: s.indexed_plays,
                     'favourites': lambda s: s.favs, 'updated': lambda s: s.updated * 1000}[field]
            sets = (s for s in self.sets.values() if not (s.deleted or s.taken or s.nsfw and not nsfw)
                    # The filter looks at the difficulties, not at the set.
                    and any(m.status in wanted for m in s.maps))
            queued = status == 'qualified' and field == 'ranked'
            self._sorted[key] = sorted((*[sign * (s.queued or 0) * 1000] * queued, sign * value(s), sign * s.id)
                                       for s in sets)
        return self._sorted[key]

    def _web_search(self, request):
        """The public page: without a login every option but the cursor is ignored."""
        request.params = {k: v for k, v in request.params.items() if k == 'cursor_string'}
        return self._search(request)

    def _events_page(self, request):
        params = request.params
        limit = min(50, max(5, int(params.get('limit') or 50)))
        offset = max(0, min((int(params.get('page') or 1) - 1) * limit, 10000 - limit))   # past the end: the last page
        types = {v for k, v in request.query if k in ('type', 'types[]')} & EVENTS      # none known: no filter
        since = params.get('min_date') and datetime.fromisoformat(params['min_date'][:10]).replace(tzinfo=UTC).timestamp()
        until = params.get('max_date') and datetime.fromisoformat(params['max_date'][:10]).replace(
            tzinfo=UTC).timestamp() + DAY
        order = range(len(self.events)) if params.get('sort') == 'id_asc' else range(len(self.events) - 1, -1, -1)
        found = (i for i in order for e in [self.events[i]]
                 if (not types or e[0] in types) and (not since or e[4] >= since) and (not until or e[4] < until)
                 and str(e[1]) == params.get('beatmapset_id', str(e[1])))
        picked = list(itertools.islice(found, offset, offset + limit))
        people = {self.events[i][2] for i in picked} & self.users.keys()
        return 200, {'events': [self._event(i) for i in picked], 'reviewsConfig': {'max_blocks': 100},
                     'users': [self._person(self.users[u]) for u in sorted(people) if self.users[u].visible]}

    def _event(self, i):
        kind, sid, uid, comment, t, discussion = self.events[i]
        out = {'id': i + 1, 'type': kind, 'comment': comment, 'created_at': iso(int(t))}
        if not kind.startswith('discussion_'):      # moderation: listed, but not who did it
            out['user_id'] = uid
        if not self.sets[sid].deleted:      # the key is missing then, and nothing else names the set
            out['beatmapset'] = self._compact(self.sets[sid])
        if discussion:
            out['discussion'] = {'id': discussion, 'beatmapset_id': sid, 'beatmap_id': None, 'user_id': uid,
                                 'message_type': 'problem', 'resolved': False, 'created_at': iso(int(t))}
        return out

    def _set_page(self, request, sid):
        s = self.sets.get(int(sid))
        if s is None or s.deleted:
            return 404, {'error': "Specified beatmapset couldn't be found."}
        people = {s.host, *(u for m in s.maps for u in m.owners), *(u for u, _ in s.noms)}
        return 200, {**self._set(s, owners=True), 'converts': [], 'user': self._person(self.users[s.host]),
                     'current_nominations': [{'beatmapset_id': s.id, 'rulesets': rulesets, 'reset': False, 'user_id': u}
                                             for u, rulesets in s.noms],
                     'related_users': [self._person(self.users[u]) for u in sorted(people)]}

    def _beatmaps(self, request):
        maps = (self.maps[i] for i in sorted(set(request.ids[:50])) if i in self.maps)
        return 200, {'beatmaps': [{**self._map(m, owners=True), 'beatmapset': self._set(self.sets[m.set], maps=False)}
                                  for m in maps if not self.sets[m.set].deleted]}

    def _users(self, request):
        request.cost = max(1, len(request.ids))
        found = (self.users[i] for i in sorted(set(request.ids[:50])) if i in self.users)
        return 200, {'users': [self._person(u) for u in found if u.visible and not u.type]}

    def _find(self, who, key=None):
        """FindForProfilePage: the id, then today's name, then a former one. None for what osu! hides."""
        who = unquote(who)
        if key != 'username' and who.isdigit() or key == 'id':
            user = self.users.get(int(who)) if who.isdigit() else None
        else:
            name = who.lstrip('@').lower()
            user = next((self.users[self.names[n]] for n in (name, name.replace('_', ' '), name.replace(' ', '_'))
                         if n in self.names), None)
        return user if user and user.visible else None

    def _user(self, request, who, mode):
        user = self._find(who, request.params.get('key'))
        if user is None or mode not in (None, *MODES):
            return 404, {'error': None}
        count = {name: len(self._listed(user.id, name)) for name in (*LISTINGS, 'guest', 'nominated')}
        return 200, {**self._person(user), 'previous_usernames': [name for name, _ in user.past], 'follower_count': user.subs * 3,
                     'mapping_follower_count': user.subs, **{f'{name}_beatmapset_count': n for name, n in count.items()}}

    def _listed(self, uid, kind):
        """The live sets one tab of a profile counts, takedowns included."""
        if kind in LISTINGS:
            ids, keep = self.hosted[uid], lambda s: s.status in LISTINGS[kind]
        elif kind == 'guest':
            ids, keep = self.owned[uid], lambda s: s.host != uid and any(
                uid in m.owners and STATES[m.status] > 0 for m in s.maps)
        else:
            ids, keep = self.nominated[uid], lambda s: s.status in NOMINATED
        return [s for s in map(self.sets.get, ids) if not s.deleted and keep(s)]

    def _listing(self, request, who, kind):
        user = self._find(who, 'id')
        if user is None or kind not in (*LISTINGS, 'guest', 'nominated', 'favourite', 'most_played'):
            return 404, {'error': None}
        if kind in ('favourite', 'most_played'):
            return 200, []
        limit = min(100, max(1, int(request.params.get('limit') or 5)))
        offset = max(0, int(request.params.get('offset') or 0))
        date = (lambda s: s.updated) if kind in ('pending', 'graveyard', 'unranked') else (lambda s: s.ranked)
        tie = (lambda s: hash((s.id, offset))) if self.shuffle_ties else (lambda s: s.id)
        rows = sorted(self._listed(user.id, kind), key=lambda s: (-date(s), tie(s)))
        return 200, [self._set(s) for s in rows[offset:offset + limit]]

    def _group(self, request):
        people = [self._person(u) for u in sorted(self.users.values(), key=lambda u: u.name) if u.alumni and u.visible]
        return 200, f'<script id="json-users" type="application/json">{json.dumps(people)}</script>'.encode()

    def _guild(self, request, which):
        want = 'current' if which == 'relevantInfo' else 'former'
        catch = lambda modes: ['catch' if m == 'fruits' else m for m in modes]
        return 200, {'users': [{
            'osuId': u.id, 'username': u.past[-1][0] if u.past else u.name, 'isBn': want == 'current', 'isNat': False,
            'modesInfo': [{'mode': m, 'level': 'full'} for m in catch(u.modes)] if want == 'current' else [],
            'history': [{'mode': m, 'kind': 'joined'} for m in catch(u.modes)], 'bnDuration': 400, 'natDuration': 0,
        } for u in self.users.values() if u.bn == want]}

    # ---- What osu! says about one thing ----

    def _person(self, u):
        return {'id': u.id, 'username': u.name, 'avatar_url': f'https://a.ppy.sh/{u.id}', 'country_code': 'XX',
                'default_group': 'default', 'is_active': u.visible, 'is_bot': u.type == 2, 'is_deleted': u.deleted,
                'is_online': False, 'is_supporter': False, 'last_visit': None, 'profile_colour': None}

    def _compact(self, s):
        cover = f'https://assets.ppy.sh/beatmaps/{s.id}/covers/'
        return {'id': s.id, 'user_id': s.host, 'creator': s.creator, 'title': s.title, 'title_unicode': s.title,
                'artist': s.artist, 'artist_unicode': s.artist, 'status': s.status, 'play_count': s.plays,
                'favourite_count': s.favs, 'nsfw': s.nsfw, 'offset': 0, 'source': '', 'spotlight': False, 'track_id': None,
                'video': False, 'covers': {'cover': cover + 'cover.jpg', 'card': cover + 'card.jpg',
                                           'list': cover + 'list.jpg', 'slimcover': cover + 'slimcover.jpg'}}

    def _set(self, s, maps=True, owners=False):
        """BeatmapsetTransformer. Only a set's own page and /beatmaps carry `owners`."""
        url = f'https://osu.ppy.sh/takedown/{s.id}' if s.taken else None
        out = {**self._compact(s), 'bpm': 180, 'can_be_hyped': STATES[s.status] in (-1, 0, 3), 'deleted_at': None,
               'is_scoreable': STATES[s.status] > 0, 'last_updated': iso(s.updated), 'ranked': STATES[s.status],
               'nominations_summary': {'current': s.nom_count, 'eligible_main_rulesets': s.eligible and list(s.eligible),
                                       'required_meta': {'main_ruleset': 2, 'non_main_ruleset': 1}},
               'ranked_date': iso(s.ranked), 'rating': 9.5, 'submitted_date': iso(s.updated), 'tags': '',
               'availability': {'download_disabled': s.taken, 'more_information': url}}
        if maps:
            out['beatmaps'] = [self._map(m, owners) for m in s.maps]
        return out

    def _map(self, m, owners=False):
        out = {'id': m.id, 'beatmapset_id': m.set, 'mode': m.mode, 'mode_int': MODES.index(m.mode), 'status': m.status,
               'ranked': STATES[m.status], 'user_id': m.owners[0], 'version': m.version, 'playcount': m.plays,
               'passcount': m.plays // 5, 'difficulty_rating': 5.1, 'total_length': 120, 'convert': False,
               'is_scoreable': STATES[m.status] > 0, 'deleted_at': None, 'last_updated': iso(self.sets[m.set].updated)}
        if owners:
            out['owners'] = [{'id': u, 'username': self.users[u].name} for u in m.owners]
        return out

    # ---- Doing one thing on purpose ----

    def _save(self, s, status=None):
        """Saving a set sends it to the search index; a play alone does not."""
        if status:
            self.by_status[s.status].discard(s.id)
            self.by_status[status].add(s.id)
            s.status = status
        s.indexed_plays = s.plays
        self._sorted.clear()

    def _emit(self, kind, s, uid=None, comment=None, discussion=None):
        if discussion:
            comment = {**(comment or {}), 'beatmap_discussion_id': discussion, 'beatmap_discussion_post_id': discussion}
        self.events.append((kind, s.id, uid, comment, self._t, discussion))

    def _approve(self, s, status, only=None):
        """Beatmapset::setApproved, the only thing that writes a status or a ranked date."""
        now = int(self._t)
        for m in s.maps:
            if only is None or m.id in only:
                m.status = status
            elif STATES[status] > 0 and m.status in ('wip', 'pending'):
                m.status = 'graveyard'
        if status == 'pending':
            s.waited, s.queued = now - s.queued if s.status == 'qualified' else 0, None
        elif status == 'qualified':         # a set sent back keeps its place in the queue, less a day a week away
            s.queued = now - min(s.waited, 6 * DAY) + (min((now - s.dq[0]) // (7 * DAY), 7) * DAY if s.dq else 0)
        s.ranked = now if STATES[status] > 0 else None
        self._save(s, status)

    def _eligible(self, s):
        """BeatmapsetMainRuleset: the mode with most difficulties, then most by the host, then most nominated."""
        def leaders(counts):
            return [m for m in MODES if counts[m] == max(counts.values())] if counts else []
        best = leaders(Counter(m.mode for m in s.maps))
        if len(best) > 1:
            best = leaders(Counter(m.mode for m in s.maps if m.owners[0] == s.host))
        if len(best) > 1:
            best = leaders(Counter(r for _, rulesets in s.noms for r in rulesets or () if r in best)) or best
        return sorted(best)

    def _needs(self, s):
        """The rulesets still to be nominated: the main one twice, the others once."""
        main, given = self._eligible(s), Counter(r for _, rulesets in s.noms for r in rulesets or ())
        return [m for m in MODES if any(d.mode == m for d in s.maps)
                for _ in range((2 if main == [m] else 1) - given[m])] or main[1:]

    def _nominator(self, s, mode):
        taken = {s.host, *(u for u, _ in s.noms), *(s.dq[1] if s.dq else ())}
        able = [u for u in self.users.values() if u.bn and mode in u.modes and u.id not in taken and u.visible]
        return self.rng.choice([u for u in able if u.bn == 'current'] or able or [
            u for u in self.users.values() if u.visible and u.id not in taken]).id

    def nominate(self, sid, uid=None, rulesets=None):
        s = self.sets[sid]
        if s.status != 'pending' or uid in (u for u, _ in s.noms):
            raise ValueError(f'{uid} cannot nominate {sid} ({s.status})')
        rulesets = list(rulesets or self._needs(s)[:1])
        if not rulesets:
            raise ValueError(f'{sid} has no main ruleset and can never be qualified')
        uid = uid or self._nominator(s, rulesets[0])
        self._emit('nominate', s, uid, {'modes': rulesets})
        s.noms.append([uid, rulesets])
        self.nominated[uid].add(sid)
        s.nom_count, s.eligible = sum(len(r) for _, r in s.noms), self._eligible(s)
        self._save(s)
        if len(s.eligible) == 1 and not self._needs(s):
            if s.dq and s.dq[1] != {u for u, _ in s.noms}:
                s.waited = 0
            self._emit('qualify', s)
            self._approve(s, 'qualified')

    def qualify(self, sid, nominators=()):
        """Nominate a pending set until it is qualified, by these people first."""
        nominators = list(nominators)
        while self.sets[sid].status == 'pending':
            self.nominate(sid, nominators.pop(0) if nominators else None)

    def rank(self, sid):
        if self.sets[sid].status == 'pending':
            self.qualify(sid)
        if self.sets[sid].status != 'qualified':
            raise ValueError(f'{sid} is {self.sets[sid].status}')
        self._emit('rank', self.sets[sid])
        self._approve(self.sets[sid], 'ranked')

    def disqualify(self, sid, by=None):
        """Back to pending from qualified, or from ranked; on a pending set this resets its nominations."""
        s = self.sets[sid]
        if s.status not in ('qualified', 'ranked', 'pending'):
            raise ValueError(f'{sid} is {s.status}')
        by, gone, discussion = by or self._nominator(s, s.maps[0].mode), [u for u, _ in s.noms], next(self._disc_ids)
        if s.status == 'pending':
            self._emit('nomination_reset', s, by, {'nominator_ids': gone}, discussion)
        else:
            self._emit('disqualify', s, by, {'nominator_ids': gone, 'beatmap_ids': [m.id for m in s.maps]}, discussion)
        for uid in gone:
            self._emit('nomination_reset_received', s, uid, {'source_user_id': by, 'source_user_username':
                                                             self.users[by].name}, discussion)
            self.nominated[uid].discard(sid)
        s.noms, s.nom_count, s.eligible = [], 0, None
        if s.status != 'pending':
            s.dq = (int(self._t), set(gone))
            self._approve(s, 'pending')

    def love(self, sid, beatmap_ids=None):
        """Only these difficulties are loved; the others are left in the graveyard."""
        if STATES[self.sets[sid].status] > 0:
            raise ValueError(f'{sid} is {self.sets[sid].status}')
        self._emit('love', self.sets[sid], self._nominator(self.sets[sid], 'osu'))
        self._approve(self.sets[sid], 'loved', beatmap_ids)

    def remove_from_loved(self, sid):
        if self.sets[sid].status != 'loved':
            raise ValueError(f'{sid} is {self.sets[sid].status}')
        self._emit('remove_from_loved', self.sets[sid], self._nominator(self.sets[sid], 'osu'), {'reason': 'x'})
        self._approve(self.sets[sid], 'pending')

    def delete(self, sid):
        """No event. The site refuses this for a ranked set, so there it stands for staff hiding one by hand."""
        self.sets[sid].deleted = True
        self._save(self.sets[sid])

    def take_down(self, sid, taken=True):
        """No event: the set leaves the search and stays everywhere else."""
        self.sets[sid].taken = taken
        self._save(self.sets[sid])

    def toggle_nsfw(self, sid):
        s = self.sets[sid]
        self._emit('nsfw_toggle', s, s.host, {'old': s.nsfw, 'new': not s.nsfw})
        s.nsfw = not s.nsfw
        self._save(s)

    def change_owners(self, beatmap_id, uids):
        m, uids = self.maps[beatmap_id], list(dict.fromkeys(uids))
        if not 0 < len(uids) <= 10 or any(not self.users[u].visible for u in set(uids) - set(m.owners)):
            raise ValueError(f'osu! refuses these owners: {uids}')
        if set(uids) == set(m.owners):
            return
        s, before = self.sets[m.set], m.owners
        m.owners = uids
        for uid in {*before, *uids}:
            here = any(uid in other.owners for other in s.maps)
            (self.owned[uid].add if here else self.owned[uid].discard)(s.id)
        people = [{'id': u, 'username': self.users[u].name} for u in uids]
        self._emit('beatmap_owner_change', s, s.host, {
            'beatmap_id': m.id, 'beatmap_version': m.version, 'new_user_id': uids[0],
            'new_user_username': people[0]['username'], 'new_users': people})
        s.eligible = None
        self._save(s)

    def rename(self, uid, name):
        """No event here, and the sets keep the old name as `creator`."""
        user = self.users[uid]
        user.past.append((user.name, int(self._t)))
        user.name = name
        self.names[name.lower()] = uid      # the old name keeps leading here too

    def restrict(self, uid):
        self.users[uid].restricted = True

    def unrestrict(self, uid):
        self.users[uid].restricted = False

    def delete_user(self, uid):
        self.rename(uid, f'DeletedUser_{uid}')
        self.users[uid].deleted = True

    def play(self, beatmap_id, times):
        self.maps[beatmap_id].plays += times
        self.sets[self.maps[beatmap_id].set].plays += times

    def favourite(self, sid, times=1):
        self.sets[sid].favs += times
        self._save(self.sets[sid])

    def new_set(self, host=None, maps=None, status='pending', nominators=(), nsfw=False):
        """A new set, brought to `status` the way osu! does it. `maps` is [(mode, [owner ids]), ...]."""
        while host is None or not self.users[host].visible:
            host = self._pick(self._hosts)
        s = self._make(int(self._t), 'pending', host, maps)
        s.nsfw = nsfw
        self._save(s)
        if status in ('qualified', 'ranked'):
            self.qualify(s.id, nominators)
        if status == 'ranked':
            self.rank(s.id)
        if status == 'loved':
            self.love(s.id)
        return s.id

    # ---- Time passing ----

    def advance(self, hours):
        """Let the world live: every change of state goes through the methods above, so its events are right."""
        end = self._t + hours * 3600
        while self._t < end:
            chunk = min(end, self._t + DAY)
            self._grow((chunk - self._t) / DAY)
            while self._t < chunk:
                self._hour(min(chunk, self._t + 3600))

    def _grow(self, days):
        rng, now = self.rng, self._t
        sets = [s for s in self.sets.values() if STATES[s.status] > 0 and not s.deleted]
        fresh = [1 / (1 + (now - s.ranked) / DAY) for s in sets]
        weights = itertools.accumulate((s.plays + 100) ** .5 * (1 + 30 * f) for s, f in zip(sets, fresh))
        picks = min(2 * len(sets), int(len(sets) * days) + 3)
        for i in rng.choices(range(len(sets)), cum_weights=list(weights), k=picks):
            s = sets[i]
            grown = (s.plays * .001 + 3000 * fresh[i]) * rng.expovariate(1) * days * len(sets) / picks
            for m in s.maps:
                plays = int(grown / len(s.maps) * 2 * rng.random() + rng.random())
                m.plays += plays
                s.plays += plays
            if favs := int(grown * .003 + rng.random()):
                s.favs += favs
                s.indexed_plays = s.plays       # a favourite saves the set
        self._sorted.clear()
        people = list(self.users.values())
        for u in rng.choices(people, k=int(len(people) * .1 * days) + 1):
            u.subs = max(0, u.subs + rng.choice((-1, 1, 1, 1 + u.subs // 200)))

    def _hour(self, end):
        rng, share, busy = self.rng, (end - self._t) / DAY, max(3, len(self.sets) / 6200)
        people = [u for u in self.users.values() if not u.deleted]
        def any_set(*statuses):
            ids = sorted(i for status in statuses for i in self.by_status[status] if not self.sets[i].deleted)
            return self.sets[rng.choice(ids)] if ids else None
        def owners(s):
            m, uid = rng.choice(s.maps), self._pick(self._guests)
            if self.users[uid].visible:
                self.change_owners(m.id, [uid] if rng.random() < .5 else [*m.owners[:9], uid])
        def swap_bn(_):
            old = [u for u in people if u.bn == 'current']
            rng.choice(old).bn = 'former'
            new = rng.choice(people)
            new.bn, new.modes = 'current', new.modes or [rng.choice(MODES)]
        def anyone(want=lambda u: True):
            found = [u for u in people if want(u)]
            return rng.choice(found) if found else None
        for rate, choose, act in (
                (1.3 * busy, lambda: True, lambda _: self.new_set()),
                (2.6 * busy, lambda: any_set('pending'), lambda s: self._needs(s) and self.nominate(s.id)),
                (.15 * busy, lambda: any_set('qualified', 'pending'), lambda s: s.noms and self.disqualify(s.id)),
                (.02, lambda: any_set('ranked'), lambda s: self.disqualify(s.id)),
                (.4, lambda: any_set('graveyard', 'pending'), lambda s: self.love(
                    s.id, None if rng.random() < .5 else {m.id for m in s.maps[:-1]} or None)),
                (.05, lambda: any_set('loved'), lambda s: self.remove_from_loved(s.id)),
                (.2, lambda: any_set('graveyard', 'pending'), lambda s: self.delete(s.id)),
                (.04, lambda: any_set(*BOARD), lambda s: self.delete(s.id)),
                (.15, lambda: any_set(*BOARD, 'qualified'), lambda s: self.take_down(s.id)),
                (.05, lambda: next((s for s in self.sets.values() if s.taken), None), lambda s: self.take_down(s.id, False)),
                (1, lambda: any_set(*BOARD, 'qualified'), owners),
                (.08, lambda: any_set(*BOARD), lambda s: self.toggle_nsfw(s.id)),
                (max(.4, len(people) / 1700), anyone, lambda u: self.rename(u.id, self._name())),
                (max(.12, len(people) / 40000), anyone, lambda u: self.restrict(u.id)),
                (.1, lambda: anyone(lambda u: u.restricted), lambda u: self.unrestrict(u.id)),
                (.02, anyone, lambda u: self.delete_user(u.id)),
                (.05, anyone, swap_bn),
                (9 * busy, lambda: any_set('pending', 'qualified'), lambda s: self._emit(
                    rng.choice(('issue_resolve', 'issue_reopen', 'kudosu_gain', 'genre_edit')), s, s.host))):
            for _ in range(int(rate * share + rng.random())):
                if thing := choose():
                    self._t += (end - self._t) * rng.random() * .1
                    act(thing)
        self._t = end
        for sid in sorted(self.by_status['qualified']):         # a queue is emptied in one go, on one second
            if self.sets[sid].queued <= end - 7 * DAY and not self.sets[sid].deleted:
                self.rank(sid)

    # ---- The world on its first day ----

    def _name(self):
        while True:
            name = ''.join(self.rng.choices(SYLLABLES, k=3)).capitalize()
            name += self.rng.choice(('', '', '_', ' ', '-')) + self.rng.choice(('', str(self.rng.randrange(1000)), 'x'))
            if name.strip().lower() not in self.names:
                return name.strip()

    def _pick(self, weights):
        return self.rng.choices(weights[0], cum_weights=weights[1])[0]

    def _build(self, n_users, n_sets):
        rng, now = self.rng, int(self._t)
        uid = 700_000
        for _ in range(n_users):
            uid += rng.randrange(1, 60)
            self.users[uid] = User(uid, self._name(), int(rng.lognormvariate(1.5, 1.8)))
            self.names[self.users[uid].name.lower()] = uid
        ids, people = list(self.users), list(self.users.values())
        for u in rng.sample(people, n_users // 8):
            u.past = [(self._name(), now - rng.randrange(5 * 365 * DAY))]
            self.names[u.past[0][0].lower()] = u.id
        weigh = lambda share, least: (ids, list(itertools.accumulate(
            rng.lognormvariate(0, 1.5) * (rng.random() < share) + least for _ in ids)))
        self._hosts, self._guests = weigh(.73, 1e-9), weigh(.9, .3)
        staff = rng.sample(people, max(14, n_users // 9))
        self._staff = defaultdict(list)     # {(year, mode): who nominated then}
        for i, u in enumerate(staff):
            u.bn = 'current' if i < len(staff) * .26 else 'former' if i < len(staff) * .94 else 'unlisted'
            u.alumni = u.bn == 'former' and rng.random() < .35
            u.modes = rng.sample(MODES, 2) if rng.random() < .1 else [MODES[i % 4] if i < 8 else self._mode()]
            first = rng.randrange(2016, 2027) if u.bn == 'current' else rng.randrange(2007, 2024)
            for year in range(first, 2100 if u.bn == 'current' else first + 1 + rng.randrange(6)):
                for mode in u.modes:
                    self._staff[year, mode] += [u.id] * min(40, int(rng.lognormvariate(1, 1.2)) + 1)
        for u in rng.sample(people, max(5, n_users // 45)) + rng.sample(staff, 2 + len(staff) // 100):
            u.restricted = True
        for u in rng.sample(people, 1 + n_users // 300):
            u.name, u.deleted = f'DeletedUser_{u.id}', True
        for u in rng.sample(people, 2 + n_users // 3000):
            u.type = 2
        first = int(datetime(2007, 10, 6, tzinfo=UTC).timestamp())
        dates = sorted(first + int((now - first - 60) * rng.random() ** .85) for _ in range(n_sets))
        for i in range(1, n_sets):
            if rng.random() < .1:
                dates[i] = dates[i - 1]         # one run ranks several, on the same second
        statuses = rng.choices(('ranked', 'approved', 'loved'), (89, 3, 8), k=n_sets)
        for t, status in zip(dates, statuses):
            self._make(t, status)
        for sid in rng.sample(list(self.sets), 3 + n_sets // 900):
            self.sets[sid].taken = True
        for _ in range(4 + n_sets // 1100):
            self._make(now - rng.randrange(6 * DAY), 'qualified')
        for _ in range(12 + n_sets // 200):
            self._make(now - rng.randrange(60 * DAY), rng.choice(('pending', 'pending', 'wip', 'graveyard')))
        history = []                            # the last weeks of the feed
        for s in self.sets.values():
            if s.ranked and s.ranked > now - 30 * DAY:
                t = s.ranked - (7 * DAY if s.status == 'ranked' else 0)
                history += [(kind, s.id, u, None, at, None) for kind, u, at in (
                    [('love', staff[0].id, t)] if s.status == 'loved' else [('qualify', None, t)]
                    + [('rank', None, s.ranked)] * (s.status != 'qualified'))]
                history += [('nominate', s.id, u, {'modes': r}, t - 3600 * (2 - i), None) for i, (u, r) in enumerate(s.noms)]
        self.events = sorted(history, key=lambda e: e[4])
        self._sorted.clear()

    def _mode(self):
        return self.rng.choices(MODES, (78, 9, 5, 8))[0]

    def _make(self, t, status, host=None, maps=None):
        """One set as it would look after a life of its own; its nominations are filled in, not its events."""
        rng, roll = self.rng, self.rng.random
        host = host or self._pick(self._hosts)
        sid = self._last = self._last + rng.randrange(1, 40)
        if maps is None:
            n, main = rng.choices((1, 2, 3, 4, 5, 6, 8, 11), (15, 12, 18, 19, 15, 10, 8, 3))[0], self._mode()
            modes = [main] * n
            if roll() < .055 and n > 2:         # never a tie, so that the main mode is clear
                few = rng.randrange(1, (n + 1) // 2)
                modes[-few:] = [rng.choice([m for m in MODES if m != main])] * few
            guests, only_guests, maps = roll() < .62, roll() < .02, []
            for mode in modes:
                owners = [self._pick(self._guests)] if only_guests or guests and roll() < .5 else [host]
                while roll() < .06 or only_guests and host in owners:
                    owners = [u for u in owners if u != host or not only_guests] + [self._pick(self._guests)]
                maps.append((mode, list(dict.fromkeys(owners))))
        name = next((old for old, until in self.users[host].past if t < until), self.users[host].name)
        popularity, main = rng.lognormvariate(9.4, 2) if STATES[status] > 0 else 5, Counter(m for m, _ in maps).most_common(1)[0][0]
        made = [Map(next(self._map_ids), sid, mode, owners, int(popularity * (.2 + 2 * roll())), status, f'{mode} {i}')
                for i, (mode, owners) in enumerate(maps)]
        s = self.sets[sid] = Set(sid, host, name, status, made)
        s.title, s.artist = f'{rng.choice(WORDS)} {rng.choice(WORDS)}', rng.choice(WORDS)
        s.updated, s.favs, s.nsfw = t - rng.randrange(DAY, 40 * DAY), int(s.plays * .004 * roll()), roll() < .02
        s.ranked = t if STATES[status] > 0 else None
        year = int(iso(t)[:4])
        wanted = 0 if status in ('wip', 'graveyard') else rng.randrange(2) if status == 'pending' or year == 2007 else 2
        if status == 'qualified':
            s.queued = t
        elif status == 'loved':
            if len(made) > 1 and roll() < .35:
                made[-1].status = 'graveyard'
            wanted = int(roll() < .03)          # nominated once, loved in the end: no listing shows it
        elif status != 'pending' and year < 2019 and roll() < .06:
            wanted = rng.choice((1, 3))         # old records lost one, or kept those of before a disqualification
        for mode in [main] * wanted + (list({m for m, _ in maps} - {main}) if wanted > 1 else []):
            taken = {host, *(u for u, _ in s.noms if mode == main)}
            able = [u for u in self._staff[year, mode] if u not in taken] or [
                u for (_, m), ids in self._staff.items() if m == mode for u in ids if u not in taken]
            uid = rng.choice(able) if able else None
            mine = next((n for n in s.noms if n[0] == uid), None)
            if mine and mode not in mine[1]:
                mine[1].append(mode)
            elif uid and not mine:
                s.noms.append([uid, [mode]])
        s.nom_count = sum(len(rulesets) for _, rulesets in s.noms)
        s.eligible = self._eligible(s)
        if year < 2022 and status != 'pending':
            s.noms = [[u, None] for u, _ in s.noms]         # rulesets were not written down yet
            s.nom_count, s.eligible = s.nom_count if roll() < .6 else 0, s.eligible if roll() < .5 else None
        self.maps.update((m.id, m) for m in made)
        self.hosted[host].add(sid)
        self.by_status[status].add(sid)
        for uid in {u for m in made for u in m.owners}:
            self.owned[uid].add(sid)
        for uid, _ in s.noms:
            self.nominated[uid].add(sid)
        return s


class Firebase:
    """The Realtime Database REST API: a tree of names and values, with nothing empty in it."""
    INDEX, FORBIDDEN = re.compile(r'0|[1-9]\d*'), re.compile(r'[.$#\[\]/\x00-\x1f\x7f]|^$')

    def __init__(self, url, secret):
        self.url, self.secret, self.root = url, secret, {}
        self.downloaded = self.uploaded = 0         # bytes on the wire, both ways

    def answer(self, request):
        if request.params.get('auth') != self.secret:
            return 401, b'{"error":"Permission denied"}'
        body, path = b'', [unquote(p) for p in request.path.removesuffix('.json').split('/') if p]
        if request.method in ('PUT', 'PATCH'):
            body = json.dumps(request.json, allow_nan=False) if request.body is None else request.body
            body = body.encode() if isinstance(body, str) else body
            self.uploaded += len(body)
            # The real one refused our 2 MB nomination index on 2026-12-29; its exact limit is not public.
            if len(body) > 1_000_000 and request.params.get('writeSizeLimit') != 'unlimited':
                return 400, (b'{"error":"Data to write exceeds the maximum size that can be modified '
                             b'with a single request."}')
        elif request.method not in ('GET', 'DELETE'):
            raise NotImplementedError(f'firebase {request.method}')
        try:
            if request.method == 'PATCH':
                changes = json.loads(body)
                if not isinstance(changes, dict):
                    raise ValueError('PATCH wants an object')
                self.update({'/'.join([*path, k.strip('/')]): v for k, v in changes.items()})
            elif request.method != 'GET':
                self.update({'/'.join(path): json.loads(body or 'null')})
        except ValueError as e:
            return 400, json.dumps({'error': str(e)}).encode()
        if request.params.get('print') == 'silent':
            return 204, b''
        value = json.loads(body) if body else None      # a write is sent back in full, and billed
        if request.method == 'GET':
            value = self._at(path)
            shallow = request.params.get('shallow') == 'true' and isinstance(value, dict)
            value = dict.fromkeys(value, True) if shallow else self._shown(value)
        sent = json.dumps(value, separators=(',', ':')).encode()
        zipped = 'gzip' in request.headers.get('Accept-Encoding', '') and len(sent) > 200
        self.downloaded += len(gzip.compress(sent, 6)) if zipped else len(sent)
        return 200, sent

    def get(self, path=''):
        """What a reader would get, without counting it."""
        return self._shown(self._at([p for p in path.split('/') if p]))

    def update(self, changes):
        """Write {path: value} all together or not at all."""
        cleaned = {tuple(p for p in path.split('/') if p): self._clean(value) for path, value in changes.items()}
        for path in cleaned:
            if any(self.FORBIDDEN.search(p) for p in path):
                raise ValueError(f'invalid path {path}')
            if any(path[:n] in cleaned for n in range(len(path))):
                raise ValueError(f'{path} is inside another path of the same update')
        for path, value in cleaned.items():
            self.root = self._with(self.root, path, value) or {}

    def _with(self, node, path, value):
        if not path:
            return value
        node = node if isinstance(node, dict) else {}
        node[path[0]] = self._with(node.get(path[0]), path[1:], value)
        if node[path[0]] is None:
            del node[path[0]]
        return node or None

    def _at(self, path):
        node = self.root or None
        for part in path:
            node = node.get(part) if isinstance(node, dict) else None
        return node

    def _clean(self, value):
        if isinstance(value, list):
            value = {str(i): v for i, v in enumerate(value)}
        if isinstance(value, dict):
            for key in value:
                if self.FORBIDDEN.search(key):
                    raise ValueError(f'invalid key {key!r}')
            return {k: v for k, x in value.items() if (v := self._clean(x)) is not None} or None
        if isinstance(value, str) and len(value) > 10 * 1024 * 1024 // 4 and len(value.encode()) > 10 * 1024 * 1024:
            raise ValueError('a string is over 10 MB')
        return value

    def _shown(self, value):
        """Keys come back in order, and a dict of small numbers comes back as a list."""
        if not isinstance(value, dict):
            return value
        numbers = [int(k) for k in value if self.INDEX.fullmatch(k)]
        if len(numbers) == len(value) and max(numbers) < 2 * len(value):
            return [self._shown(value.get(str(i))) for i in range(max(numbers) + 1)]
        order = sorted(value, key=lambda k: (0, int(k), '') if self.INDEX.fullmatch(k) else (1, 0, k))
        return {k: self._shown(value[k]) for k in order}


OSU, API = r'osu\.ppy\.sh', r'osu\.ppy\.sh/api/v2'
ROUTES = [(re.compile(pattern), kind, name) for pattern, kind, name in (
    (OSU + '/oauth/token', 'token', '_token'),
    (API + '/beatmapsets/search', 'search', '_search'),
    (API + '/beatmapsets/events', 'events', '_events_page'),
    (API + r'/beatmapsets/(\d+)', 'set', '_set_page'),
    (API + '/beatmaps', 'beatmaps', '_beatmaps'),
    (API + '/users', 'users', '_users'),
    (API + r'/users/([^/]+)/beatmapsets/(\w+)', 'listing', '_listing'),
    (API + r'/users/([^/]+)(?:/(\w+))?', 'user', '_user'),
    (OSU + r'/users/([^/]+)/beatmapsets/(\w+)', 'web listing', '_listing'),
    (OSU + '/beatmapsets/search', 'web search', '_web_search'),
    (OSU + '/groups/16', 'group', '_group'),
    (r'bn\.mappersguild\.com/api/users/(relevantInfo|loadPreviousBnAndNat)', 'guild', '_guild'),
)]
