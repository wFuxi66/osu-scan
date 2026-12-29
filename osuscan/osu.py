"""The one way this project talks to osu!, for the website and the hourly update alike.

A read has three outcomes: the answer, NotFound, or Unreadable. An error is never an answer.
"""
import copy
import os
import threading
import time
from collections import Counter, deque
from email.utils import parsedate_to_datetime

import requests

HOST = 'https://osu.ppy.sh'
API = f'{HOST}/api/v2'

# osu! asks for at most 60 requests a minute. The website and the update share one key and
# cannot see each other, so each keeps to its own part.
UPDATE_PER_MINUTE = 45
SITE_PER_MINUTE = 15

IDS_PER_CALL = 50       # osu! silently ignores the ids after the 50th
# osu! allows 1200 points a minute, and a call for names costs one point per name. Counted as
# one request each, 24 of those calls would already be refused.
NAMES_WEIGHT = 3


class NotFound(Exception):
    """osu! answered, and there is no such thing (or it is hidden)."""


class Unreadable(Exception):
    """osu! did not answer, so nothing is known."""


class Busy(Unreadable):
    """We did not ask: too many of our own requests are waiting. Nothing is wrong with osu!."""


def seconds_to_wait(retry_after):
    """Retry-After is a number of seconds or a date. A minute when it is neither."""
    try:
        return max(0.0, float(retry_after))
    except (TypeError, ValueError):
        try:
            return max(0.0, parsedate_to_datetime(retry_after).timestamp() - time.time())
        except (TypeError, ValueError, OverflowError):
            return 60.0


class Pacer:
    """At most `per_minute` requests in any 60 seconds, and none while osu! asked us to wait."""

    def __init__(self, per_minute, queue=None):
        self.per_minute, self.queue = per_minute, queue     # the longest wait for our own limit
        self.sent = deque()
        self.held_until = 0.0
        self.lock = threading.Lock()

    def wait(self, weight=1, deadline=None):
        while True:
            with self.lock:
                now = time.monotonic()
                while self.sent and self.sent[0] <= now - 60:
                    self.sent.popleft()
                over = len(self.sent) + weight - self.per_minute
                if now >= self.held_until and over <= 0:
                    self.sent.extend([now] * weight)
                    return
                free_at = max(self.held_until, self.sent[over - 1] + 60 if over > 0 else 0)
                ours = self.sent[over - 1] + 60 - now if over > 0 and now >= self.held_until else 0
            if self.queue is not None and ours > self.queue:
                raise Busy(f'{ours:.0f}s of waiting for our own limit')
            if deadline is not None and free_at > deadline:
                raise Unreadable(f'osu! wants {free_at - now:.0f}s of silence first')
            # Looks again after waking: another thread may have been told to wait longer.
            time.sleep(min(max(free_at - now, 0.01), 5))

    def hold(self, seconds):
        with self.lock:
            self.held_until = max(self.held_until, time.monotonic() + seconds)


class Osu:
    """`patience` is how many seconds one read may take in all, waiting included; `queue` how many
    of them it may wait for our own limit before it raises Busy."""

    def __init__(self, per_minute, patience, queue=None):
        self.pacer = Pacer(per_minute, queue)
        self.patience = patience
        self.pauses = (0, 1, 5, 15, 45)     # before each try of a read
        self.deadline = None        # a time.monotonic() no read may go past
        self.session = requests.Session()
        self.key = {'token': None, 'ends': 0.0}
        self.token_lock = threading.Lock()
        self.requests, self.seconds = Counter(), Counter()
        self.answers = 0            # reads osu! answered, also with "not found"

    def within(self, seconds):
        """The same client, with the same limit and key, whose reads all end `seconds` from now."""
        same = copy.copy(self)
        same.deadline = time.monotonic() + seconds
        return same

    def _send(self, kind, weight, deadline, send):
        """One request with its waits and retries. Returns a response that is not an outage."""
        problem = 'no time left'
        for pause in self.pauses:
            if time.monotonic() + pause > deadline:
                break
            time.sleep(pause)
            self.pacer.wait(weight, deadline)
            started = time.monotonic()
            try:
                response = send(timeout=max(1, min(30, deadline - started)))
            except requests.RequestException as e:
                problem = type(e).__name__      # never the message: it can hold a secret
                continue
            finally:
                self.requests[kind] += 1
                self.seconds[kind] += time.monotonic() - started
            if response.status_code == 429:
                self.pacer.hold(seconds_to_wait(response.headers.get('Retry-After')))
                self.requests['refused (429)'] += 1
                problem = 'rate limited'
            elif response.status_code >= 500:
                problem = f'error {response.status_code}'
            else:
                return response
        raise Unreadable(f'{kind}: {problem}')

    def _authorization(self, deadline):
        with self.token_lock:
            if time.time() > self.key['ends']:
                response = self._send('token', 1, deadline, lambda timeout: self.session.post(
                    f'{HOST}/oauth/token', timeout=timeout, data={
                        'client_id': os.environ.get('OSU_CLIENT_ID'),
                        'client_secret': os.environ.get('OSU_CLIENT_SECRET'),
                        'grant_type': 'client_credentials', 'scope': 'public'}))
                if response.status_code != 200:
                    raise Unreadable(f'osu! refused our key ({response.status_code}): check '
                                     'OSU_CLIENT_ID and OSU_CLIENT_SECRET')
                try:
                    answer = response.json()
                    self.key.update(token=answer['access_token'],
                                    ends=time.time() + answer.get('expires_in', 86400) - 300)
                except (ValueError, KeyError, TypeError):
                    raise Unreadable('token: no key in the answer') from None
            return {'Authorization': f"Bearer {self.key['token']}", 'Accept': 'application/json'}

    def get(self, path, kind, params=None, weight=1, *, holds):
        """The JSON of an answer. One without the key it `holds`, or that is no list (`holds` None), is broken, not empty."""
        deadline = time.monotonic() + self.patience
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        for _ in range(2):
            headers = self._authorization(deadline)
            response = self._send(kind, weight, deadline, lambda timeout: self.session.get(
                f'{API}/{path}', params=params, headers=headers, timeout=timeout))
            if response.status_code != 401:
                break
            self.key['ends'] = 0.0      # revoked early: one new token, one more try
        if response.status_code == 404:
            self.answers += 1
            raise NotFound(path)
        if response.status_code != 200:
            raise Unreadable(f'{kind}: answer {response.status_code}')
        try:
            answer = response.json()
        except ValueError:
            raise Unreadable(f'{kind}: not JSON') from None
        if not isinstance(answer, dict if holds else list) or holds and answer.get(holds) is None:
            raise Unreadable(f'{kind}: no {holds or "list"} in the answer')
        self.answers += 1
        return answer

    # ---- The reads this project makes ----

    def events(self, types, page):
        """What happened to mapsets, newest first."""
        return self.get('beatmapsets/events', 'events', {
            'types[]': types, 'limit': 50, 'page': page, 'sort': 'id_desc'}, holds='events')['events']

    def search(self, cursor=None, status=None, kind='map pages'):
        """One page of up to 50 mapsets, oldest first, so that new ones land at the end."""
        params = {'sort': 'ranked_asc', 'nsfw': 'true', 's': status, 'cursor_string': cursor}
        answer = self.get('beatmapsets/search', kind, {k: v for k, v in params.items() if v}, holds='beatmapsets')
        if answer.get('error'):
            raise Unreadable(f'{kind}: the search is broken')
        return answer

    def total(self, status):
        """How many mapsets osu! has, or None. With a sort order, or no status, it never says more than 10,000."""
        n = self.get('beatmapsets/search', 'totals', {'s': status, 'nsfw': 'true'}, holds='beatmapsets').get('total')
        return None if n == 10_000 else n

    def mapset(self, sid):
        return self.get(f'beatmapsets/{sid}', 'mapsets', holds='status')

    def beatmaps(self, ids):
        """Difficulties with all their authors, which listings leave out."""
        return self.get('beatmaps', 'authors', {'ids[]': ids}, holds='beatmaps')['beatmaps']

    def names(self, ids):
        """{id: name}. A missing id proves nothing: only its profile says whether it is gone."""
        users = self.get('users', 'names', {'ids[]': ids}, weight=NAMES_WEIGHT, holds='users')['users']
        return {u['id']: u['username'] for u in users}

    def profile(self, who, key='id'):
        return self.get(f'users/{requests.utils.quote(str(who), safe="")}', 'profiles', {'key': key}, holds='username')

    def listing(self, uid, kind, offset=0):
        """Up to 100 of someone's mapsets: ranked (with qualified), loved, guest or nominated."""
        return self.get(f'users/{uid}/beatmapsets/{kind}', f'{kind} lists', {'limit': 100, 'offset': offset}, holds=None)

    def whole_listing(self, uid, kind):
        """{id: mapset}. One that moves between two pages is listed twice, and kept once."""
        found, offset = {}, 0
        while page := self.listing(uid, kind, offset):
            found.update((s['id'], s) for s in page)
            offset += len(page)
            if len(page) < 100:
                break
        return found
