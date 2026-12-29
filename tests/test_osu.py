"""The one client: it stays under the limit, waits when told to, and never mixes up its three answers."""
import json
import threading
import time
import unittest
from unittest import mock

from helpers import small
from osuscan import osu as client
from osuscan.osu import NotFound, Osu, Pacer, Unreadable, seconds_to_wait


class Clock:
    """Time that only passes when someone sleeps."""

    def __init__(self):
        self.now, self.lock = 1000.0, threading.Lock()

    def sleep(self, seconds):
        with self.lock:
            self.now += seconds

    def installed(self):
        return mock.patch.multiple(client.time, monotonic=lambda: self.now, sleep=self.sleep)


class PacerTests(unittest.TestCase):
    def test_no_minute_holds_more_than_its_share(self):
        clock, pacer, sent = Clock(), Pacer(15), []
        with clock.installed():
            for n in range(200):
                clock.sleep(n % 7 * 0.6)
                pacer.wait()
                sent.append(clock.now)
        busiest = max(sum(t <= u < t + 60 for u in sent) for t in sent)
        self.assertEqual(busiest, 15)

    def test_the_website_and_the_update_together_stay_under_osus_limit(self):
        self.assertLessEqual(client.UPDATE_PER_MINUTE + client.SITE_PER_MINUTE, 60)

    def test_threads_share_one_limit(self):
        clock, pacer, sent = Clock(), Pacer(10), []

        def ask():
            for _ in range(10):
                pacer.wait()
                sent.append(clock.now)
        with clock.installed():
            threads = [threading.Thread(target=ask) for _ in range(4)]
            [t.start() for t in threads]
            [t.join() for t in threads]
        self.assertEqual(len(sent), 40)
        self.assertGreaterEqual(clock.now - 1000, 180)

    def test_retry_after_as_seconds_as_a_date_or_missing(self):
        self.assertEqual(seconds_to_wait('90'), 90)
        with mock.patch.object(time, 'time', lambda: 1_800_000_000):
            self.assertEqual(seconds_to_wait('Fri, 15 Jan 2027 08:01:30 GMT'), 90)
        self.assertEqual(seconds_to_wait(None), 60)
        self.assertEqual(seconds_to_wait('soon'), 60)


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.world = small()
        self.user = next(u for u in self.world.users.values() if u.visible)
        self.osu = Osu(1000, patience=100)

    def profile(self, fail=None):
        self.world.fail(fail)
        with self.world.installed():
            began = time.monotonic()
            try:
                return self.osu.profile(self.user.id)['username']
            finally:
                self.took = time.monotonic() - began
                self.world.fail(None)

    def first_only(self, answer):
        seen = []

        def fault(request):
            if request.kind == 'user' and not seen:
                seen.append(request)
                return answer
        return fault

    def test_waits_as_long_as_osu_asks(self):
        self.assertEqual(self.profile(self.first_only((429, 70))), self.user.name)
        self.assertGreaterEqual(self.took, 70)

    def test_a_wait_longer_than_its_patience_is_unreadable_at_once(self):
        with self.assertRaises(Unreadable):
            self.profile(lambda q: (429, 1800))
        self.assertLess(self.took, 100)
        asked = self.world.counts['user']
        with self.assertRaises(Unreadable):         # and nobody asks again before the end of it
            self.profile()
        self.assertEqual(self.world.counts['user'], asked)

    def test_a_call_for_many_names_counts_for_more_than_one(self):
        osu = Osu(45, patience=1000)
        ids = [self.user.id] * 50
        with self.world.installed():
            for _ in range(40):
                osu.names(ids)
        self.assertEqual(osu.requests['refused (429)'], 0, 'osu! counts one point per name, 1200 a minute')

    def test_an_outage_is_unreadable_and_a_404_is_not_found(self):
        for fault in (503, 'timeout', 'reset', 403):
            with self.assertRaises(Unreadable):
                self.profile(lambda q, fault=fault: fault if q.kind == 'user' else None)
        with self.assertRaises(NotFound):
            self.profile(lambda q: 404 if q.kind == 'user' else None)

    def test_an_answer_without_its_content_is_unreadable(self):
        broken = mock.patch.object(self.world, '_events_page', lambda *a: (200, {}))
        with broken, self.world.installed(), self.assertRaises(Unreadable):
            self.osu.events(['rank'], 1)

    def test_an_answer_of_another_shape_is_unreadable_for_every_read(self):
        reads = {'_events_page': lambda: self.osu.events(['rank'], 1), '_search': self.osu.search, '_set_page': lambda: self.osu.mapset(1),
                 '_beatmaps': lambda: self.osu.beatmaps([1]), '_users': lambda: self.osu.names([1]),
                 '_user': lambda: self.osu.profile(1), '_listing': lambda: self.osu.whole_listing(1, 'ranked')}
        for name, read in reads.items():
            for odd in (None, {}, [], 'text', 5, {'error': None}):
                if name == '_listing' and odd == []:
                    continue        # they have none
                with self.subTest(read=name, answer=odd), mock.patch.object(self.world, name, lambda *_: (200, json.dumps(odd).encode())), \
                        self.world.installed(), self.assertRaises(Unreadable):
                    read()

    def test_a_token_answer_without_a_token_is_unreadable(self):
        for answer in (b'<html>maintenance</html>', b'{}', b'null'):
            with mock.patch.object(self.world, '_token', lambda _: (200, answer)), self.assertRaises(Unreadable):
                self.profile()
        self.assertEqual(self.profile(), self.user.name)

    def test_a_revoked_token_is_replaced_once(self):
        self.profile()
        self.assertEqual(self.profile(self.first_only(401)), self.user.name)
        self.assertEqual(self.world.counts['token'], 2)
        with self.assertRaises(Unreadable):
            self.profile(lambda q: 401 if q.kind == 'user' else None)
        self.assertLessEqual(self.world.counts['token'], 4)

    def test_visitors_at_the_same_time_share_one_token(self):
        with self.world.installed():
            threads = [threading.Thread(target=self.osu.profile, args=(self.user.id,)) for _ in range(8)]
            [t.start() for t in threads]
            [t.join() for t in threads]
        self.assertEqual(self.world.counts['token'], 1)

    def test_no_message_holds_a_secret(self):
        for kind in ('token', 'user'):
            osu = Osu(1000, 5)
            self.world.fail(lambda q, kind=kind: 'timeout' if q.kind == kind else None)
            with self.world.installed(), self.assertRaises(Unreadable) as caught:
                osu.profile(self.user.id)
            self.assertNotIn('osu-secret', repr(caught.exception))


if __name__ == '__main__':
    unittest.main()
