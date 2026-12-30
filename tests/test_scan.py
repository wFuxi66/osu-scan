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
from osuscan.rules import COUNTED, NOMINATED
from osuscan import scan as scan_module
from osuscan.scan import MOST_SINGLE_READS, SCANS, scan
from osuscan.store import Firebase, StoreError, publish, read_manifest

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
        cls.files, cls.kept = site.files(), site.state()
        cls.updated = cls.kept['updated']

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
    def test_same_as_the_truth_for_one_request_each(self):
        costs, slow = Counter(), 0
        for user in self.visible():
            expected = truth.home(self.world, user.id)
            for mode in SCANS:
                got = self.scan(mode, user.name)
                rows = {r['id']: (r['v'], r['loved'], r['last']) for r in got['rows']}
                self.assertEqual(rows, expected[NAMES[mode]], (mode, user.id))
                self.assertEqual((got['unread'], got['truncated']), (0, False), (mode, user.id))
                costs[self.asked] += 1
                slow += self.took > 2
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

    def test_a_deleted_account_keeps_its_name_and_a_renamed_one_shows_the_new(self):
        host = max(self.visible(), key=lambda u: len(self.world.hosted[u.id]))
        for mode in ('gd', 'nominators'):
            with self.world.installed():
                known = self.published.person(host.id)[1]
            deleted, renamed = [r['id'] for r in self.scan(mode, host.name)['rows'] if self.world.users[r['id']].visible][:2]
            self.world.delete_user(deleted)
            self.world.rename(renamed, f'new {mode}')
            self.world.new_set(host.id, [('osu', [deleted]), ('osu', [renamed])], 'ranked', [deleted, renamed])
            names = {r['id']: r['name'] for r in self.scan(mode, host.name)['rows']}
            self.assertEqual((names[deleted], names[renamed]), (known[deleted], f'new {mode}'), mode)

    def test_a_map_that_slips_between_two_pages_stays_in_the_result(self):
        listed = [{'id': n, 'status': 'ranked'} for n in range(1, 120)]
        pages = {0: listed[:100], 100: listed[101:]}
        osu = mock.Mock(listing=lambda uid, kind, offset: pages[offset])
        new, gone, complete = scan_module.changes(osu, 1, 'ranked', set(range(1, 119)), 119)
        self.assertEqual((list(new), gone, complete), ([119], set(), True))

    def test_a_known_difference_is_not_read_again_for_every_visitor(self):
        user = max(self.visible(), key=lambda u: len(self.world.hosted[u.id]))
        real = self.published.person

        def one_more(uid):
            lists, *more = real(uid)
            gone = next(s for s in lists['hosted'] if not s[1])
            lists['hosted'].remove(gone)
            return {**lists, 'extra': {'ranked': 1}}, *more
        with mock.patch.object(self.published, 'person', one_more):
            self.assertFalse(self.scan('gd', user.name)['truncated'])
        self.assertEqual(self.asked, 1 + 1)     # the token

    def test_a_known_difference_does_not_hide_a_map_that_slipped(self):
        listed = [{'id': n, 'status': 'ranked'} for n in range(1, 121)]
        pages = {0: listed[:100], 100: listed[101:]}        # the 101st slipped away
        ours = {s['id'] for s in listed} - {5} | {500}      # one more left, one difference is known
        osu = mock.Mock(listing=lambda uid, kind, offset: pages[offset])
        self.assertNotIn(101, scan_module.changes(osu, 1, 'ranked', ours, 121, 1)[1])

    def test_a_very_long_list_is_not_read_to_its_end(self):
        pages = []

        def listing(uid, kind, offset):
            pages.append(offset)
            return [{'id': 10_000 - n, 'status': 'ranked'} for n in range(offset, offset + 100)]
        ours = {10_000 - n for n in range(3000)} | {5}
        new, gone, complete = scan_module.changes(mock.Mock(listing=listing), 1, 'nominated', ours, 3000)
        self.assertEqual((new, gone, complete, len(pages)), ({}, set(), True, scan_module.MOST_PAGES))
        ours = {10_000 - n for n in range(600, 3000)}
        self.assertFalse(scan_module.changes(mock.Mock(listing=listing), 1, 'nominated', ours, 3000)[2])

    def test_one_scan_ends_in_time_whatever_osu_does(self):
        host = self.visible()[0]
        for _ in range(8):
            self.world.new_set(host.id, status='ranked')
        self.world.latency = 14
        self.scan('nominators', host.name)
        self.assertGreater(self.took, 60)
        self.osu = self.osu.within(25)
        with self.world.installed():
            self.osu.deadline = time.monotonic() + 25
        got = self.scan('nominators', host.name)
        self.assertLess(self.took, 45)
        self.assertTrue(got['unread'] or got['truncated'])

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

    def test_authors_that_cannot_be_read_are_not_a_missing_person(self):
        host = self.visible()[0]
        self.world.new_set(host.id, status='ranked')
        for code in (500, 404):
            self.world.fail(lambda q: code if q.kind == 'beatmaps' else None)
            self.assertEqual(self.scan('gd', host.name)['unread'], 1, code)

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

    def test_a_counter_missing_from_a_profile_leaves_our_own_data(self):
        user = max(self.visible(), key=lambda u: len(self.world.hosted[u.id]))
        whole, real = self.scan('gd', user.name), Osu.profile
        for without in (lambda a: a.pop('ranked_beatmapset_count'), lambda a: a.update(ranked_beatmapset_count=None)):
            def profile(osu, who, key='id'):
                answer = real(osu, who, key)
                without(answer)
                return answer
            with mock.patch.object(Osu, 'profile', profile):
                partial = self.scan('gd', user.name)
            self.assertEqual((partial['rows'], partial['truncated']), (whole['rows'], True))

    def test_a_name_made_of_digits_is_a_name_first(self):
        named, other = self.visible()[:2]
        self.world.rename(named.id, str(other.id))
        self.assertEqual(self.scan('gd', str(other.id))['id'], named.id)
        self.assertEqual(self.scan('gd', other.id)['id'], other.id, 'an address of a result holds an id')

    def test_the_picture_is_the_most_played_set_they_share(self):
        sets, chosen = self.kept['sets'], 0
        for user in self.visible():
            for mode in SCANS:
                for row in self.scan(mode, user.name)['rows']:
                    host, other = (user.id, row['id']) if mode in ('gd', 'nominators') else (row['id'], user.id)
                    shared = [sid for sid, s in sets.items() if s['host'] == host and s['title'] and (
                        other in s['noms'] and s['status'] in NOMINATED if mode in ('nominators', 'bn') else
                        s['status'] in COUNTED and any(m.counted and other in m.makers for m in s['maps']))]
                    best = max(shared, key=lambda sid: (sets[sid]['plays'], sid))
                    self.assertEqual(row['art'], [best, sets[best]['title'], sets[best]['artist']], (mode, user.id, row['id']))
                    chosen += len(shared) > 1
        self.assertGreater(chosen, 20)

    def test_the_picture_of_a_set_that_left_or_just_came(self):
        titles = {1: ['One', 'A'], 2: ['Two', 'B']}
        sets = [[1, 0, '2020-01-01', 7], [2, 0, '2021-01-01', 7]]
        art = lambda sets, best: scan_module.count(sets, 'host', {}, best, titles)[0]['art']
        self.assertEqual(art(sets, {'7': 1}), [1, 'One', 'A'])
        self.assertEqual(art(sets, {'7': 5}), [2], 'the best one left: no title, so nothing calls it the most played')
        self.assertEqual(art(sets, {}), [2], 'files from before `best` existed')
        self.assertEqual(art(sets[:1], {}), [1, 'One', 'A'], 'the only one they share')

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

    def test_a_running_site_picks_up_the_next_update(self):
        with self.world.installed():
            publish(self.store, {'home': [1]}, {}, self.published.manifest)
            self.world.sleep(published_module.REFRESH_AFTER + 1)
            self.published.current()        # starts the read behind this visitor's back
            with self.published.refreshing:     # held until that read is over
                self.assertEqual(self.published.content('home'), [1])

    def test_visitors_at_the_same_time_share_one_download(self):
        with self.world.installed():
            fresh = Published(self.store)
            self.world.counts.clear()
            real = published_module.read_file

            def slow(*args, **kwargs):
                REAL_SLEEP(0.05)
                return real(*args, **kwargs)
            with mock.patch.object(published_module, 'read_file', slow):
                threads = [threading.Thread(target=fresh.gzipped, args=('mappers',)) for _ in range(8)]
                [t.start() for t in threads]
                [t.join() for t in threads]
        self.assertEqual(self.world.counts['firebase get'], 2, 'the manifest and the file')

    def test_a_silent_database_is_not_asked_by_every_visitor(self):
        with self.world.installed():
            self.world.fail(lambda q: 'timeout' if q.kind.startswith('firebase') else None)
            self.world.latency = 8
            before = self.world.counts['firebase get']
            for year in range(2008, 2020):
                with self.assertRaises(StoreError):
                    self.published.gzipped(f'year/{year}')
            self.assertEqual(self.world.counts['firebase get'] - before, 1)
            self.world.fail(None)
            self.world.sleep(published_module.QUIET + 1)
            self.published.gzipped('year/2008')

    def test_visitors_of_a_cold_start_all_get_data(self):
        with self.world.installed():
            fresh, real, got = Published(self.store), published_module.read_manifest, []

            def slow(*args, **kwargs):
                REAL_SLEEP(0.1)
                return real(*args, **kwargs)
            with mock.patch.object(published_module, 'read_manifest', slow):
                threads = [threading.Thread(target=lambda: got.append(fresh.version('home'))) for _ in range(6)]
                for t in threads:
                    t.start()
                    REAL_SLEEP(0.01)
                [t.join() for t in threads]
        self.assertEqual(got, [self.published.manifest['files']['home']] * 6)

    def test_a_file_cleaned_up_since_our_manifest_is_asked_for_again(self):
        with self.world.installed():
            for content in ([1], [2]):      # a replaced file stays for one update more
                publish(self.store, {'year/2008': content}, {}, read_manifest(self.store))
            self.assertEqual(self.published.content('year/2008'), [2])

    def test_a_refresh_keeps_what_it_read_ahead(self):
        with self.world.installed():
            for name in ('home', 'top'):
                self.published.gzipped(name)
            publish(self.store, {'home': [1], 'top': [2]}, {}, self.published.manifest)
            real, seen = published_module.read_file, []

            def visited(store, name, version, timeout):
                seen.append(name)
                if len(seen) == 1:      # a visitor comes while the new files are being read
                    threading.Thread(target=self.published._read, args=(self.published.manifest, 'home')).start()
                    REAL_SLEEP(0.02)
                return real(store, name, version, timeout)
            with mock.patch.object(published_module, 'read_file', visited):
                self.published._refresh()
                self.published.gzipped('home')
                self.published.gzipped('top')
        self.assertEqual(seen, ['home', 'top'])

    def test_a_slow_file_holds_up_only_its_own_visitors(self):
        with self.world.installed():
            fresh, real, go = Published(self.store), published_module.read_file, threading.Event()
            fresh.current()

            def slow(store, name, version, timeout):
                if name == 'top':
                    go.wait(5)
                return real(store, name, version, timeout)
            with mock.patch.object(published_module, 'read_file', slow):
                stuck = threading.Thread(target=fresh.gzipped, args=('top',))
                stuck.start()
                other = threading.Thread(target=fresh.gzipped, args=('home',), daemon=True)
                other.start()
                other.join(2)
                waited = other.is_alive()
                go.set()
                stuck.join()
                other.join()
        self.assertFalse(waited)

    def test_nothing_published_yet_says_so(self):
        with self.world.installed(), self.assertRaises(StoreError):
            Published(Firebase(self.world.firebase.url, self.world.firebase.secret, 'empty')).current()


if __name__ == '__main__':
    unittest.main()
