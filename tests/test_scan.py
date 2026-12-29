"""The four scans of the home page: right, quick, and honest about what they could not read."""
import threading
import time
import unittest
from collections import Counter
from unittest import mock

import truth
from helpers import Site, reveal, small
from osuscan import published as published_module
from osuscan.osu import SITE_PER_MINUTE, NotFound, Osu, Unreadable
from osuscan.published import Published
from osuscan import scan as scan_module
from osuscan.scan import MOST_SINGLE_READS, SCANS, scan
from osuscan.store import Firebase, StoreError, publish

REAL_SLEEP = time.sleep
NAMES = {'gd': 'guests', 'nominators': 'nominators', 'gd_hosts': 'hosts', 'bn': 'nominated'}


class Case(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        world = small()
        hide = reveal(world)
        site = Site(world)
        hide()
        site.wait(24 * 30, every=24)       # the hidden ones are known by now
        cls.files, cls.updated = site.files(), site.state()['updated']

    def setUp(self):
        self.world = small()                # the same world again, as it is at that moment
        reveal(self.world)()
        self.world.sleep(self.updated + 600 - self.world.now.timestamp())
        self.osu = Osu(1000, patience=20)
        self.store = Firebase(self.world.firebase.url, self.world.firebase.secret, 'dev')
        with self.world.installed():
            publish(self.store, self.files, {}, None, updated=self.updated)
            self.published = Published(self.store)
            self.published.current()

    def scan(self, mode, who):
        with self.world.installed():
            before, began = sum(self.osu.requests.values()), time.monotonic()
            try:
                return scan(self.osu, self.published, mode, who)
            finally:
                self.asked = sum(self.osu.requests.values()) - before
                self.took = time.monotonic() - began

    def visible(self):
        return [u for u in self.world.users.values() if u.visible]


class ScanTests(Case):
    def check_everyone(self, figures=3):
        costs, slow = Counter(), 0
        for user in self.visible():
            expected = truth.home(self.world, user.id)
            for mode in SCANS:
                got = self.scan(mode, user.name)
                rows = {r['id']: (r['v'], r['loved'], r['last'])[:figures] for r in got['rows']}
                self.assertEqual(rows, {who: e[:figures] for who, e in expected[NAMES[mode]].items()}, (mode, user.id))
                self.assertEqual((got['unread'], got['truncated']), (0, False), (mode, user.id))
                costs[self.asked] += 1
                slow += self.took > 2
        return costs, slow

    def test_same_as_the_truth_for_one_request_each(self):
        costs, slow = self.check_everyone()
        self.assertGreater(costs[1], 0.95 * sum(costs.values()), costs)
        self.assertEqual(slow, 0)

    def test_new_and_removed_maps_show_before_the_next_update(self):
        host, guest = self.visible()[:2]
        for change in ('new', 'gone'):
            if change == 'new':
                sid = self.world.new_set(host.id, [('osu', [host.id]), ('osu', [guest.id])], 'ranked')
                sid = getattr(sid, 'id', sid)
            else:
                self.world.delete(sid)
            for who, mode in ((host, 'gd'), (host, 'nominators'), (guest, 'gd_hosts')):
                got = self.scan(mode, who.name)
                self.assertEqual({r['id']: (r['v'], r['loved'], r['last']) for r in got['rows']},
                                 truth.home(self.world, who.id)[NAMES[mode]], (change, mode))
                self.assertLessEqual(self.asked, 5)
                self.assertLess(self.took, 2)

    def test_a_map_that_slips_between_two_pages_stays_in_the_result(self):
        listed = [{'id': n, 'status': 'ranked'} for n in range(1, 120)]
        pages = {0: listed[:100], 100: listed[101:]}
        osu = mock.Mock(listing=lambda uid, kind, offset: pages[offset])
        new, gone, complete = scan_module.changes(osu, 1, 'ranked', set(range(1, 119)), 119)
        self.assertEqual((list(new), gone, complete), ([119], set(), True))

    def test_says_when_a_list_or_a_new_map_could_not_be_read(self):
        host = self.visible()[0]
        self.world.new_set(host.id, status='ranked')
        self.world.fail(lambda q: 500 if q.kind == 'listing' else None)
        self.assertTrue(self.scan('gd', host.name)['truncated'])
        self.world.fail(lambda q: 500 if q.kind == 'set' else None)
        self.assertEqual(self.scan('nominators', host.name)['unread'], 1)
        self.world.fail(None)
        for _ in range(MOST_SINGLE_READS + 2):
            self.world.new_set(host.id, status='ranked')
        got = self.scan('nominators', host.name)
        self.assertEqual(got['unread'], 3)
        self.assertLess(self.asked, MOST_SINGLE_READS + 5)

    def test_not_found_and_not_readable_are_different_answers(self):
        with self.assertRaises(NotFound):
            self.scan('gd', 'nobody is called this')
        for odd in ('.', '..', '...'):
            with self.assertRaises(NotFound):
                self.scan('gd', odd)
        self.world.fail(lambda q: 'timeout' if 'osu.ppy.sh' in q.url else None)
        with self.assertRaises(Unreadable):
            self.scan('gd', 'nobody is called this')

    def test_while_osu_is_silent_our_own_data_answers_and_says_so(self):
        user = max(self.visible(), key=lambda u: len(self.world.hosted[u.id]))
        whole = self.scan('gd', user.name)
        self.world.fail(lambda q: 503 if 'osu.ppy.sh' in q.url else None)
        partial = self.scan('gd', user.name.upper())
        self.assertEqual(partial['rows'], whole['rows'])
        self.assertTrue(partial['truncated'])

    def test_a_name_made_of_digits_is_a_name_first(self):
        named, other = self.visible()[:2]
        self.world.rename(named.id, str(other.id))
        self.assertEqual(self.scan('gd', str(other.id))['id'], named.id)
        self.assertEqual(self.scan('gd', other.id)['id'], other.id, 'an address of a result holds an id')

    def test_our_data_missing_is_never_an_empty_result(self):
        self.world.fail(lambda q: 503 if '/people/' in q.path else None)
        with self.assertRaises(StoreError):
            self.scan('gd', self.visible()[0].name)


class PublishedTests(Case):
    def test_visitors_never_wait_for_the_next_update(self):
        with self.world.installed():
            first = self.published.version('mappers')
            self.world.firebase.downloaded = 0
            for _ in range(20):
                self.published.gzipped('mappers')
            once = self.world.firebase.downloaded
            self.published.gzipped('mappers')
            self.assertEqual(self.world.firebase.downloaded, once, 'read once, kept')
            self.world.fail(lambda q: 503 if 'firebase' in q.kind else None)
            self.world.sleep(published_module.REFRESH_AFTER + 1)
            self.assertEqual(self.published.version('mappers'), first, 'the last good data stays up')
        self.world.fail(None)

    def test_visitors_at_the_same_time_share_one_download(self):
        with self.world.installed():
            fresh = Published(self.store)
            self.world.counts.clear()
            real = published_module.read_file

            def slow(*args):
                REAL_SLEEP(0.05)
                return real(*args)
            with mock.patch.object(published_module, 'read_file', slow):
                threads = [threading.Thread(target=fresh.gzipped, args=('mappers',)) for _ in range(8)]
                [t.start() for t in threads]
                [t.join() for t in threads]
        self.assertEqual(self.world.counts['firebase get'], 2, 'the manifest and the file')

    def test_nothing_published_yet_says_so(self):
        with self.world.installed(), self.assertRaises(StoreError):
            Published(Firebase(self.world.firebase.url, self.world.firebase.secret, 'empty')).current()


if __name__ == '__main__':
    unittest.main()
