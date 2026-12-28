import os
import unittest
from datetime import datetime, timezone
from unittest import mock

os.environ.setdefault('OSU_CLIENT_ID', 'test-client')
os.environ.setdefault('OSU_CLIENT_SECRET', 'test-secret')

import app as web_app


def clock(*date):
    patched = mock.patch.object(web_app, 'datetime')
    patched.start().now.return_value = datetime(*date, tzinfo=timezone.utc)
    return patched


class HomeTests(unittest.TestCase):
    def setUp(self):
        web_app.GZIP_CACHE.clear()
        self.addCleanup(web_app.GZIP_CACHE.clear)
        self.client = web_app.app.test_client()
        self.store = {}
        patch = mock.patch.object(web_app, 'get_leaderboard_data', side_effect=self.store.get)
        patch.start()
        self.addCleanup(patch.stop)

    def land(self, path, **data):
        self.store[web_app.next_path(path)] = data

    def home(self, *date):
        patched = clock(*date)
        try:
            return self.client.get('/api/home')
        finally:
            patched.stop()

    def test_january_opens_on_the_year_that_just_ended(self):
        for date, year in (((2026, 12, 31), 2026), ((2027, 1, 1), 2026), ((2027, 1, 31), 2026), ((2027, 2, 1), 2027)):
            patched = clock(*date)
            self.assertEqual(web_app.featured_year(), year, date)
            page = self.client.get('/years').get_data(as_text=True)
            patched.stop()
            self.assertIn(f'<h1 id="title">{year} in mapping</h1>', page)
            self.assertIn(f'LAST = {date[0]}', page, 'the new year is on the timeline at once')

    def test_a_year_is_over_once_both_scans_started_after_it(self):
        self.land('mapper_years/years/2026', last_scan='2027-01-01T00:00:05')
        for stamp, over in (('2026-12-31T23:59:00+00:00', False), ('2027-01-01T00:40:00+00:00', True)):
            self.land('bn_years/years/2026', last_scan=stamp)
            self.assertEqual(self.home(2027, 1, 1).get_json()['over'], over)

    def test_sends_the_leaders_of_every_board_and_their_covers(self):
        rows = [{'osu_id': i, 'username': f'M{i}', 'by_mode': {'osu': 9 - i, 'taiko': 1}, 'map': [i, 't', 'a']} for i in range(1, 8)]
        self.land('mapper_years/years/2026', last_scan='a', ranked=rows, gds=rows)
        self.land('bn_years/years/2026', last_scan='a', noms=rows)
        self.land('mapper_art', maps={'2': [22, 't', 'a']})
        self.land('mappers', last_scan='a', mappers=[
            {'osu_id': 1, 'username': 'Played', 'playcount': 9, 'profile_ranked_sets': 1},
            {'osu_id': 2, 'username': 'Sets', 'playcount': 5, 'profile_ranked_sets': 1, 'profile_guest_sets': 4, 'own_favs': 3}])
        self.land('leaderboard', last_scan='a', top_bns=[{'osu_id': 2, 'username': 'Sets', 'total': 7}],
                  duos=[{'bn1_id': 1, 'bn1_name': 'A', 'bn2_id': 2, 'bn2_name': 'B', 'count': 3}])
        r = self.home(2026, 12, 28)
        d = r.get_json()
        self.assertIn('max-age', r.headers['Cache-Control'])
        self.assertEqual([len(d['boards'][b]) for b in ('ranked', 'gds', 'noms')], [5, 5, 5])
        self.assertEqual(d['boards']['ranked'][0], {'id': 1, 'name': 'M1', 'v': 9, 'art': [1, 't', 'a']})
        self.assertEqual([(b['board'], b['id'], b['v']) for b in d['all_time']],
                         [('mappers', 1, 9), ('sets', 2, 5), ('favs', 2, 3), ('bns', 2, 7), ('duos', 1, 3)])
        self.assertEqual(d['all_time'][1]['art'], [22, 't', 'a'])
        self.assertEqual(self.home(2026, 12, 28).get_json(), d, 'the kept copy is the same answer')

    def test_nothing_published_yet_is_empty_and_not_kept(self):
        r = self.home(2026, 12, 28)
        self.assertEqual((r.get_json()['all_time'], r.headers['Cache-Control']), ([], 'no-store'))

    def test_pages_open(self):
        web_app.RESULTS_CACHE['t'] = {'username': '<b>x', 'title_prefix': 'Nominated for', 'unread_sets': 1,
                                      'leaderboard': [{'mapper_id': 1, 'mapper_name': '</script>', 'total_gds': 2}]}
        self.addCleanup(web_app.RESULTS_CACHE.pop, 't')
        for path, code in (('/', 200), ('/leaderboard', 200), ('/results_view/t', 200), ('/results_view/gone', 404)):
            page = self.client.get(path)
            self.assertEqual(page.status_code, code, path)
            self.assertEqual(page.get_data(as_text=True).count('</script>'), 1, 'names cannot close the script')


if __name__ == '__main__':
    unittest.main()
