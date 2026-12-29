"""The website, asked the way a browser asks it."""
import gzip
import json
import os
import re
import threading
import unittest
from unittest import mock

import truth
from helpers import Site, reveal, small

FIREBASE = {'FIREBASE_URL': 'https://fake.firebaseio.test', 'FIREBASE_SECRET': 'secret'}
with mock.patch('dotenv.load_dotenv'), mock.patch.dict(os.environ, FIREBASE):
    import app as site
from osuscan.osu import NotFound, Osu, Unreadable
from osuscan.published import Published
from osuscan.store import StoreError, connect, publish

BROWSER = {'Accept-Encoding': 'gzip'}
OUR_OSU = site.osu        # with the limits visitors meet; the tests replace it


class SettingsTests(unittest.TestCase):
    def test_the_site_reads_without_the_key_and_the_update_does_not_write_without_it(self):
        with mock.patch.dict(os.environ, {'FIREBASE_URL': FIREBASE['FIREBASE_URL'], 'FIREBASE_SECRET': ''}):
            with mock.patch('requests.Session.request') as asked:
                asked.return_value.status_code = 200
                connect('preprod', only_reads=True).get('manifest')
            self.assertFalse(asked.call_args.kwargs['params']['auth'])
            with self.assertRaises(StoreError):
                connect('preprod')

    def test_visitors_behind_the_same_proxy_are_told_apart(self):
        seen = set()
        for n in (1, 2):
            with site.app.test_request_context(headers={'CF-Connecting-IP': f'1.1.1.{n}', 'X-Forwarded-For': f'1.1.1.{n}, 10.0.0.1'}):
                seen.add(site.visitor())
        self.assertEqual(seen, {'1.1.1.1', '1.1.1.2'})


class WebCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        world = small()
        reveal(world)
        cls.files = Site(world).files()

    def setUp(self):
        self.world = small()
        reveal(self.world)
        self.world.sleep(3600)
        with self.world.installed():
            publish(site.published.store, self.files, {}, None, updated=int(self.world.now.timestamp()))
        for name, value in (('published', Published(site.published.store)), ('osu', Osu(1000, patience=20))):
            patch = mock.patch.object(site, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        site.RESULTS.clear()
        site.limiter.reset()
        self.client = site.app.test_client()

    def ask(self, path, method='get', fail=None, **kwargs):
        self.world.fail(fail)
        try:
            with self.world.installed():
                return getattr(self.client, method)(path, **kwargs)
        finally:
            self.world.fail(None)

    def scan(self, username, mode='gd', **kwargs):
        return self.ask('/api/start_scan', 'post', data={'username': username, 'mode': mode}, **kwargs)

    def someone(self):
        return max((u for u in self.world.users.values() if u.visible), key=lambda u: len(self.world.hosted[u.id]))


def firebase_down(request):
    return 503 if request.kind.startswith('firebase') else None


def osu_down(request):
    return 'timeout' if 'osu.ppy.sh' in request.url else None


class PageTests(WebCase):
    def test_every_page_opens_with_and_without_data(self):
        for fail in (None, firebase_down):
            for path in ('/', '/leaderboard', '/leaderboard?board=duos', '/leaderboard?board=nonsense', '/years'):
                self.assertEqual(self.ask(path, fail=fail).status_code, 200, (path, fail))
            site.published = Published(site.published.store)

    def test_shared_links_of_the_preview_still_arrive(self):
        answer = self.ask('/next/leaderboard?board=favs&mode=taiko')
        self.assertEqual((answer.status_code, answer.headers['Location']), (301, '/leaderboard?board=favs&mode=taiko'))
        self.assertEqual(self.ask('/next/results_view/gone').headers['Location'], '/results_view/gone')
        self.assertEqual(self.ask('/next//evil.example').status_code, 404)

    def test_every_file_a_page_needs_is_there_and_kept_for_good(self):
        for page in ('/', '/leaderboard', '/years'):
            html = self.ask(page).get_data(as_text=True)
            links = re.findall(r'(?:src|href)="(/static/[^"]+)"', html)
            self.assertTrue(links, page)
            for link in links:
                answer = self.ask(link.replace('&amp;', '&'))
                self.assertEqual(answer.status_code, 200, link)
                self.assertIn('immutable', answer.headers['Cache-Control'], link)
                answer.close()

    def test_the_first_picture_is_asked_for_before_the_scripts_run(self):
        """And only the one the page then shows: any other would be a download for nothing."""
        year = self.files['home']['year']
        first = {'/leaderboard': self.files['top']['mappers']['rows'][0]['art'],
                 '/leaderboard?board=duos': self.files['top']['duos']['rows'][0]['art'],
                 '/years': self.files[f'year/{year}']['ranked'][0][3],
                 f'/years?year={year}&board=noms': self.files[f'year/{year}']['noms'][0][3],
                 '/leaderboard?mode=osu': None, '/years?mode=osu': None, '/years?year=2007': None}
        for page, art in first.items():
            html = self.ask(page).get_data(as_text=True)
            self.assertEqual(re.findall(r'rel="preload" as="image".*/beatmaps/(\d+)/', html), [str(art[0])] if art else [], page)

    def test_asks_no_other_company_for_the_font(self):
        for page in ('/', '/leaderboard', '/years'):
            self.assertNotIn('fonts.g', self.ask(page).get_data(as_text=True))

    def test_a_shared_link_has_a_picture_and_words(self):
        for page in ('/', '/leaderboard', '/years'):
            html = self.ask(page).get_data(as_text=True)
            picture = re.search(r'property="og:image" content="https://[^/"]+(/static/card[^"]+)"', html)
            self.assertEqual(self.ask(picture[1]).mimetype, 'image/jpeg')
            self.assertRegex(html, r'og:title" content="[^"]{8,}"')
            self.assertRegex(html, r'og:description" content="[^"]{40,200}"')

    def test_pages_cannot_be_framed_or_sniffed(self):
        headers = self.ask('/').headers
        self.assertNotIn("script-src 'unsafe", headers['Content-Security-Policy'])
        self.assertIn("default-src 'self';", headers['Content-Security-Policy'])
        self.assertEqual((headers['X-Frame-Options'], headers['X-Content-Type-Options']), ('SAMEORIGIN', 'nosniff'))


class DataTests(WebCase):
    def test_a_versioned_file_is_kept_for_good_and_any_other_is_checked(self):
        with self.world.installed():
            version = site.published.version('mappers')
        kept = self.ask(f'/data/mappers.{version}.json', headers=BROWSER)
        self.assertIn('immutable', kept.headers['Cache-Control'])
        self.assertEqual(json.loads(gzip.decompress(kept.data)), json.loads(json.dumps(self.files['mappers'])))
        old = self.ask('/data/mappers.older.json', headers=BROWSER)
        self.assertEqual(old.headers['Cache-Control'], 'no-cache')
        again = self.ask('/data/mappers', headers={**BROWSER, 'If-None-Match': old.headers['ETag']})
        self.assertEqual((again.status_code, again.data), (304, b''))

    def test_big_files_come_from_the_mirror_and_only_from_there_or_here(self):
        with mock.patch.object(site, 'MIRROR', 'https://mirror.test/copy'):
            for page, file in (('/leaderboard?board=sets&mode=osu', 'mappers'), ('/years', 'year/')):
                html = self.ask(page).get_data(as_text=True)
                self.assertRegex(html, rf'rel="preload" as="fetch" crossorigin href="https://mirror\.test/copy/data/{file}')
                self.assertIn('data-mirror="https://mirror.test/copy"', html)
        self.assertNotIn('mirror.test', self.ask('/years').get_data(as_text=True))
        self.assertRegex(site.POLICY, r"connect-src 'self' ?(https://[a-z.0-9]+)?;")

    def test_a_browser_without_gzip_gets_plain_json(self):
        self.assertEqual(self.ask('/data/home').get_json(), json.loads(json.dumps(self.files['home'])))

    def test_what_is_not_for_visitors_is_not_served(self):
        for name in ('state', 'people/00', 'manifest', '../manifest', 'nonsense', 'year/9999'):
            self.assertEqual(self.ask(f'/data/{name}').status_code, 404, name)
        before = self.world.counts['firebase get']
        self.ask('/data/year/9999')
        self.assertEqual(self.world.counts['firebase get'], before, 'made-up names cost no download')

    def test_a_failed_read_is_an_error_and_never_an_empty_answer(self):
        for path in ('/data/mappers', '/data/year/2020', '/api/host_guests/700023'):
            answer = self.ask(path, fail=firebase_down)
            self.assertEqual((answer.status_code, answer.headers['Cache-Control']), (503, 'no-store'), path)
            self.assertNotIn('secret', answer.get_data(as_text=True))

    def test_leaving_out_a_host(self):
        host = next(int(h) for name, shard in self.files.items() if name.startswith('guests/') for h in shard)
        expected = truth.boards(self.world)['gd_host_guests']['hosts'][host]['guests']
        found = self.ask(f'/api/host_guests/{host}').get_json()['guests']
        self.assertEqual({(int(g), m): c[:2] for g, modes in found.items() for m, c in modes.items()},
                         {(g, m): [n[0], n[2]] for g, modes in expected.items() for m, n in modes.items()})
        self.assertEqual(self.ask('/api/host_guests/1').get_json(), {'guests': {}}, 'nobody guested for them')


class ScanTests(WebCase):
    def test_a_scan_answers_with_the_address_of_its_result(self):
        user = self.someone()
        answer = self.scan(user.name)
        self.assertEqual(answer.get_json(), {'result': f'gd-{user.id}'})
        page = self.ask(f'/results_view/gd-{user.id}').get_data(as_text=True)
        self.assertIn(user.name, page)

    def test_a_result_survives_a_restart(self):
        user = self.someone()
        address = '/results_view/' + self.scan(user.name).get_json()['result']
        before = self.ask(address).get_data(as_text=True)
        site.RESULTS.clear()        # the server restarted
        self.assertEqual(self.ask(address).get_data(as_text=True), before)

    def test_a_partial_result_is_shown_without_scanning_twice(self):
        user = self.someone()
        self.world.new_set(user.id, status='ranked')
        address = '/results_view/' + self.scan(
            user.name, fail=lambda q: 500 if q.kind == 'listing' else None).get_json()['result']
        before = sum(self.world.counts.values())
        self.assertIn('could not be read just now', self.ask(address).get_data(as_text=True))
        self.assertEqual(sum(self.world.counts.values()), before)
        with self.world.installed():
            self.world.sleep(300)
        self.assertNotIn('could not be read just now', self.ask(address).get_data(as_text=True), 'and soon made again')

    def test_a_scan_ends_in_time_whatever_osu_does(self):
        user = self.someone()
        for _ in range(8):
            self.world.new_set(user.id, status='ranked')
        slow, began = lambda q: self.world.sleep(14) if 'osu.ppy.sh' in q.url else None, self.world.now
        self.assertEqual(self.scan(user.name, 'nominators', fail=slow).status_code, 200)
        self.assertLess((self.world.now - began).total_seconds(), 45)

    def test_a_result_our_database_cannot_give_is_not_a_missing_page(self):
        page = self.ask(f'/results_view/gd-{self.someone().id}', fail=firebase_down)
        self.assertEqual(page.status_code, 503)
        self.assertNotIn('expired', page.get_data(as_text=True))

    def test_many_visitors_get_our_own_data_and_no_false_alarm(self):
        site.osu = OUR_OSU
        users = [u for u in self.world.users.values() if u.visible][:24]
        for n, user in enumerate(users):
            address = self.scan(user.name, headers={'X-Forwarded-For': f'9.9.9.{n}'}).get_json()['result']
            self.assertNotIn('could not be read just now', self.ask(f'/results_view/{address}').get_data(as_text=True))
        self.assertEqual(self.scan(str(users[0].id)).status_code, 200, 'an id we know')
        self.assertIn('Many people', self.scan('no one we know').get_json()['error'])

    def test_a_hanging_osu_leaves_threads_for_the_pages(self):
        began, held = threading.Barrier(5), threading.Event()

        def hang(*_):
            began.wait(5)
            held.wait(5)
            raise Unreadable('at last')
        with mock.patch.object(site, 'scan', hang), self.world.installed():
            waiting = [threading.Thread(target=self.client.application.test_client().post, args=('/api/start_scan',),
                                        kwargs={'data': {'username': 'x', 'mode': 'gd'}}) for _ in range(4)]
            [t.start() for t in waiting]
            began.wait(5)
            answer = self.client.post('/api/start_scan', data={'username': 'x', 'mode': 'gd'})
            held.set()
            [t.join() for t in waiting]
        self.assertEqual(answer.status_code, 503)
        self.assertIn('Many people', answer.get_json()['error'])

    def test_results_do_not_pile_up(self):
        for user in [u for u in self.world.users.values() if u.visible][:10]:
            self.scan(user.name)
        with self.world.installed():
            self.world.sleep(site.KEEP_RESULTS + 1)
        self.scan(self.someone().name)
        self.assertEqual(len(site.RESULTS), 1)

    def test_osu_being_silent_is_not_user_not_found(self):
        silent, missing = self.scan('no one we know', fail=osu_down), self.scan('no one we know')
        self.assertEqual((silent.status_code, missing.status_code), (503, 404))
        self.assertNotIn('not found', silent.get_json()['error'])
        self.assertIn('not found', missing.get_json()['error'])

    def test_a_refresh_that_could_not_start_is_tried_again(self):
        with self.world.installed():
            before = site.published.current()
            self.world.sleep(301)
            with mock.patch.object(threading.Thread, 'start', side_effect=RuntimeError("can't start new thread")):
                self.assertIs(site.published.current(), before)
            with mock.patch.object(threading.Thread, 'start', autospec=True) as started:
                site.published.current()
            started.assert_called_once()

    def test_a_visitor_who_asks_too_much_is_told_so(self):
        answers = [self.client.post('/api/start_scan', headers={'X-Forwarded-For': f'{n}.1.1.1, 9.9.9.9'})
                   for n in range(11)]
        self.assertEqual([a.status_code for a in answers], [400] * 10 + [429], 'a made-up first address changes nothing')
        self.assertIn('Too many', answers[-1].get_json()['error'])

    def test_made_up_addresses_do_not_use_up_the_scans_of_everyone(self):
        uids = [u.id for u in self.world.users.values()][:12]
        with self.world.installed():
            site.published.current()
            with mock.patch.object(site, 'run_scan', side_effect=NotFound('x')) as scans:
                for uid in uids:
                    last = self.client.get(f'/results_view/gd-{uid}')
        self.assertLessEqual(scans.call_count, 10)
        self.assertEqual((last.status_code, last.mimetype), (429, 'text/html'))
        self.assertIn('Reload this page in a minute', last.get_data(as_text=True))

    def test_addresses_that_are_no_result(self):
        for address in ('a2b9c1d0-1111-2222-3333-444455556666', 'gd-', 'gd-x', 'other-5', 'gd-99999999999', 'gd-²',
                        'gd-' + '9' * 5000):
            self.assertEqual(self.ask(f'/results_view/{address}').status_code, 404, address)

    def test_a_name_cannot_close_the_script_or_the_page(self):
        user = self.someone()
        self.world.rename(user.id, '</script><b>x')
        self.scan(str(user.id))
        page = self.ask(f'/results_view/gd-{user.id}').get_data(as_text=True)
        self.assertNotIn('</script><b>', page)


if __name__ == '__main__':
    unittest.main()
