"""The update as the workflow starts it: what reaches the database, and what must never reach it."""
import contextlib
import gzip
import io
import json
import os
import tempfile
import unittest
from unittest import mock

import truth
from helpers import Killed, reveal, small
from fake_osu import World
from osuscan import boards, mirror, run, seed, state
from osuscan.osu import Osu
from osuscan.store import Firebase, read_file, read_manifest

URL, SECRET = 'https://fake.firebaseio.test', 'database-secret'


class RunCase(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.state_file = os.path.join(folder.name, 'state.json.gz')
        env = mock.patch.dict(os.environ, {
            'FIREBASE_URL': URL, 'FIREBASE_SECRET': SECRET, 'FIREBASE_NS': 'dev', 'STATE_FILE': self.state_file})
        env.start()
        self.addCleanup(env.stop)
        start = os.path.join(folder.name, '2026.json.gz')       # the real one is about real maps
        with gzip.open(start, 'wt') as f:
            json.dump({'plays': {}, 'favs': {}}, f)
        mock.patch.object(seed, 'STARTS', {2026: start}).start()
        self.addCleanup(mock.patch.stopall)
        for name in ('SEED_NS', 'ACCEPT', 'GITHUB_OUTPUT'):
            os.environ.pop(name, None)
        self.world = self.new_world()

    def new_world(self):
        world = small()
        reveal(world)
        world.firebase.url, world.firebase.secret = URL, SECRET
        return world

    def run_it(self, *arguments, fail=None, **env):
        out = io.StringIO()
        self.world.fail(fail)
        try:
            with mock.patch.dict(os.environ, env), mock.patch.object(run, 'load_dotenv'), \
                    self.world.installed(), contextlib.redirect_stdout(out):
                return run.main(list(arguments))
        finally:
            self.world.fail(None)
            self.log = out.getvalue()
            self.assertNotIn(SECRET, self.log)
            self.assertNotIn('osu-secret', self.log)

    def published(self):
        """Every file a visitor can reach, read back the way the site reads it."""
        with self.world.installed():
            store = Firebase(URL, SECRET, 'dev')
            manifest = read_manifest(store)
            return {name: json.loads(gzip.decompress(read_file(store, name, version)), object_hook=numbers)
                    for name, version in manifest['files'].items() if name != 'state'}

    def assert_true(self):
        self.assertEqual(truth.differences(truth.figures(truth.boards(self.world)),
                                           truth.figures_of_files(self.published())), [])


def numbers(table):
    """JSON turned the ids into text."""
    return {int(k) if k.isdigit() else k: v for k, v in table.items()}


class RunTests(RunCase):
    def test_publishes_the_truth_then_only_what_changed(self):
        self.assertEqual(self.run_it(), 0, self.log)
        self.assert_true()
        first, down = self.world.firebase.uploaded, self.world.firebase.downloaded
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertLess(self.world.firebase.uploaded - first, first / 3)
        self.assertIn('requests in', self.log)
        self.world.advance(1)
        down = self.world.firebase.downloaded
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertLess(self.world.firebase.downloaded - down, 20_000, 'an update reads the manifest only')

    def test_restoring_an_older_backup_keeps_how_the_years_began(self):
        self.run_it()
        self.assertEqual(sorted(state.load()['starts']), [2026])
        backup = self.state_file + '.backup'
        with open(self.state_file, 'rb') as old, open(backup, 'wb') as f:
            f.write(old.read())
        self.world.advance(6 * 24)      # from 28 December into January
        self.run_it()
        start = state.load()['starts'][2027]
        self.assertEqual(self.run_it('restore', backup), 0, self.log)
        self.assertEqual(state.load()['starts'][2027], start)
        self.assertIn('[2026, 2027]', self.log)

    def test_the_totals_of_every_day_are_written_once(self):
        folder = os.path.join(os.path.dirname(self.state_file), 'history')
        with mock.patch.dict(os.environ, {'HISTORY_FOLDER': folder}):
            for _ in range(2):
                self.assertEqual(self.run_it(), 0, self.log)
            for _ in range(5):
                self.world.advance(12)
                self.assertEqual(self.run_it(), 0, self.log)
        names = sorted(os.listdir(folder))
        self.assertIn(len(names), (2, 3, 4))
        self.assertEqual(len({name[7:17] for name in names}), len(names))
        with gzip.open(os.path.join(folder, names[-1]), 'rt') as f:
            last = json.load(f)
        self.assertEqual(last['day'], names[-1][7:17])
        kept = state.load()
        self.assertEqual(last['plays'].keys() - {str(m.id) for s in kept['sets'].values() for m in s['maps']}, set())
        self.assertGreater(min(sum(last['plays'].values()), len(last['favs'])), 0)

    def test_the_totals_of_a_day_are_kept_even_when_nothing_is_published(self):
        self.run_it()
        self.world.advance(24)
        folder = os.path.join(os.path.dirname(self.state_file), 'history')
        with mock.patch.dict(os.environ, {'HISTORY_FOLDER': folder}), mock.patch('osuscan.run.nonsense', return_value=['x']):
            self.assertEqual(self.run_it(), 1)
        self.assertEqual(len(os.listdir(folder)), 1)

    def test_old_files_go_away(self):
        for _ in range(6):
            self.assertEqual(self.run_it(), 0, self.log)
            self.world.advance(5)
        manifest = self.world.firebase.get('dev/v2/manifest')
        kept = self.world.firebase.get('dev/v2/files')
        self.assertLessEqual(len(kept['mappers']), 2)
        self.assertIn(dict(manifest['files'])['mappers'], kept['mappers'])

    def test_the_mirror_has_what_browsers_ask_for_now_and_what_they_did_before(self):
        folder = os.path.join(os.path.dirname(self.state_file), 'mirror')
        held = lambda: {os.path.relpath(os.path.join(at, name), os.path.join(folder, 'data')).replace(os.sep, '/')
                        for at, _, names in os.walk(folder) for name in names}
        addresses = lambda: {f'{name}.{version}.json' for name, version in self.world.firebase.get('dev/v2/manifest')['files']
                             if name.partition('/')[0] in mirror.BIG}
        self.run_it(MIRROR_FOLDER=folder)
        first = addresses()
        self.assertEqual(held(), first)
        self.world.advance(5)
        self.assertEqual(self.run_it(MIRROR_FOLDER=folder), 0, self.log)
        second = addresses()
        self.assertNotEqual(first, second)
        self.assertEqual(held(), first | second)
        for address in second:
            name, version, _ = address.split('.')
            with self.world.installed():
                content = gzip.decompress(read_file(Firebase(URL, SECRET, 'dev'), name, version))
            with open(os.path.join(folder, 'data', address), 'rb') as f:
                self.assertEqual(f.read(), content, address)

    def test_never_touches_the_old_paths_or_another_namespace(self):
        self.world.firebase.update({'dev/bn_years/x': 1, 'preprod/mappers/x': 2})
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertEqual(self.world.firebase.get('preprod'), {'mappers': {'x': 2}})
        self.assertEqual(self.world.firebase.get('dev/bn_years'), {'x': 1})

    def test_a_lost_state_goes_on_from_the_published_copy(self):
        self.run_it()
        os.remove(self.state_file)
        self.world.advance(1)
        before = sum(self.world.counts.values())
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertIn('published copy', self.log)
        self.assertLess(sum(self.world.counts.values()) - before, 60)

    def test_the_state_is_copied_once_a_day_and_an_older_one_never_wins_over_the_copy(self):
        outputs = self.state_file + '.outputs'

        def copied(hours):
            self.world.advance(hours)
            open(outputs, 'w').close()
            self.assertEqual(self.run_it(GITHUB_OUTPUT=outputs), 0, self.log)
            with open(outputs) as f:
                return 'copied=yes' in f.read(), dict(self.world.firebase.get('dev/v2/manifest')['files'])['state']
        kept, first = copied(0)
        self.assertTrue(kept, 'the workflow keeps a backup then')
        self.assertEqual(copied(1), (False, first))
        with open(self.state_file, 'rb') as f:
            older = f.read()
        kept, second = copied(21)
        self.assertTrue(kept)
        self.assertNotEqual(second, first)
        with open(self.state_file, 'wb') as f:
            f.write(older)
        copied(1)
        self.assertIn('published copy', self.log)

    def test_a_copy_that_cannot_be_read_stops_the_run_instead_of_starting_over(self):
        self.run_it()
        os.remove(self.state_file)
        before = json.dumps(self.world.firebase.get('dev'))
        self.assertEqual(self.run_it(fail=lambda q: 503 if '/files/state/' in q.path else None), 1)
        self.assertEqual(json.dumps(self.world.firebase.get('dev')), before)
        self.assertFalse(os.path.exists(self.state_file))

    def test_a_write_that_fails_leaves_the_last_good_boards(self):
        self.run_it()
        before = self.published()
        self.world.advance(12)
        self.assertEqual(self.run_it(fail=lambda q: 503 if q.method == 'PATCH' else None), 1)
        self.assertEqual(self.published(), before)
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertNotEqual(self.published(), before)

    def test_a_first_read_that_is_cut_goes_on_and_publishes_only_when_whole(self):
        def cut(request):
            left[0] -= 1
            if not left[0]:
                raise Killed
        left = [60]
        with mock.patch('osuscan.update.SAVE_EVERY', 5), self.assertRaises(Killed):
            self.run_it(fail=cut)
        self.assertIsNone(self.world.firebase.get('dev'))
        while self.world.firebase.get('dev') is None:
            self.run_it()
        self.assert_true()

    def test_an_unfinished_first_read_publishes_nothing_and_says_so(self):
        self.assertEqual(self.run_it(fail=lambda q: 503 if q.kind == 'user' else None), 1, self.log)
        self.assertIn('start this again', self.log)
        self.assertIsNone(self.world.firebase.get('dev'))
        self.assertEqual(self.run_it(), 0, self.log)
        self.assert_true()

    def test_boards_that_shrink_are_kept_back_until_someone_accepts_them(self):
        self.run_it()
        before = self.published()
        for bset in [s for s in self.world.sets.values() if s.status == 'ranked'][::2]:
            self.world.delete(bset.id)
        with mock.patch.multiple('osuscan.update', MISSING_PER_PAGE=1000, VANISHED_TOLERATED=1000):     # as if it had got through
            self.world.sleep(40 * 86400)
            code = self.run_it()
            self.assertEqual(code, 1, self.log)
            self.assertIn('Not published', self.log)
            self.assertEqual(self.published(), before)
            self.assertEqual(self.run_it(ACCEPT='true'), 0, self.log)
        self.assertNotEqual(self.published(), before)

    def test_waiting_does_not_publish_what_was_refused(self):
        self.run_it()
        before, real, totals = self.published(), boards.Tally.totals, {}

        def wrong(tally):
            totals.update(real(tally))
            return {**totals, 'plays': int(totals['plays'] * times)}
        with mock.patch.object(boards.Tally, 'totals', wrong):
            for times in (1.05, .9):
                for hours in (1, 24, 24 * 30):
                    self.world.sleep(hours * 3600)
                    self.assertEqual(self.run_it(), 1, f'{times} after {hours} hours')
                    self.assertIn('Not published', self.log)
                self.assertEqual(self.published(), before)
        self.assertEqual(self.run_it(), 0, 'the mistake is gone and nothing grew since, so nobody has to accept anything')
        # A silence osu! or GitHub caused still explains more than an hour does.
        self.world.sleep(30 * 86400)
        times = 1.05
        with mock.patch.object(boards.Tally, 'totals', wrong):
            self.assertEqual(self.run_it(), 0, self.log)

    def test_restore_brings_back_the_boards_of_a_saved_state(self):
        self.run_it()
        before = self.published()
        with open(self.state_file, 'rb') as f:
            saved = f.read()
        self.world.advance(24)
        self.run_it()
        self.assertNotEqual(self.published(), before)
        kept = self.state_file + '.old'
        with open(kept, 'wb') as f:
            f.write(saved)
        with open(self.state_file, 'rb') as f:
            newer = f.read()
        self.assertEqual(self.run_it('restore', kept), 0, self.log)
        self.assertEqual(self.published(), before)
        # The workflow still has the state from before the restore: it must not win.
        with open(self.state_file, 'wb') as f:
            f.write(newer)
        self.world.advance(1)
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertIn('published copy', self.log)

    def test_a_map_whose_authors_could_not_be_read_waits(self):
        self.run_it()
        before = self.published()
        host, other = [u.id for u in self.world.users.values() if u.visible][:2]
        self.world.new_set(host, [('osu', [host, other])], 'ranked')
        self.world.advance(1)
        self.assertEqual(self.run_it(fail=lambda q: 500 if q.kind in ('events', 'beatmaps', 'set') else None), 0, self.log)
        self.assertIn('Not published yet', self.log)
        self.assertEqual(self.published(), before)
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertNotEqual(self.published(), before)

    def test_the_first_publish_waits_for_the_authors_too(self):
        self.run_it()
        os.remove(self.state_file)
        host, other = [u.id for u in self.world.users.values() if u.visible][:2]
        self.world.new_set(host, [('osu', [host, other])], 'ranked')
        self.world.advance(1)
        live = {'FIREBASE_NS': 'preprod', 'SEED_NS': 'dev'}
        self.assertEqual(self.run_it(fail=lambda q: 500 if q.kind in ('beatmaps', 'set') else None, **live), 1, self.log)
        self.assertIsNone(self.world.firebase.get('preprod/v2/manifest'))
        self.assertEqual(self.run_it(**live), 0, self.log)

    def test_a_first_read_that_osu_disagrees_with_is_not_published_and_a_later_one_is_reported(self):
        real, more = Osu.profile, 5

        def off(osu, who, key='id'):
            answer = real(osu, who, key)
            return {**answer, 'guest_beatmapset_count': answer['guest_beatmapset_count'] + more}
        with mock.patch.object(Osu, 'profile', off):
            self.assertEqual(self.run_it(), 1, self.log)
        self.assertIn('profiles agree with our counts', self.log)
        self.assertIsNone(self.world.firebase.get('dev/v2/manifest'))
        self.assertEqual(self.run_it(), 0, self.log)
        before = self.world.firebase.get('dev/v2/manifest')['updated']
        self.world.sleep(3 * 86400)
        more = 7        # another difference than the one already known
        with mock.patch.object(Osu, 'profile', off):
            self.assertEqual(self.run_it(), 1, self.log)
        self.assertGreater(self.world.firebase.get('dev/v2/manifest')['updated'], before, 'published all the same')

    def test_one_map_with_unreadable_authors_does_not_hold_back_every_update(self):
        self.run_it()
        host, other = [u.id for u in self.world.users.values() if u.visible][:2]
        self.world.new_set(host, [('osu', [host, other])], 'ranked')
        stamps = []
        for _ in range(12):
            self.world.advance(1)
            self.run_it(fail=lambda q: 500 if q.kind in ('beatmaps', 'set') else None)
            stamps.append(self.world.firebase.get('dev/v2/manifest')['updated'])
        self.assertGreaterEqual(len(set(stamps[-6:])), 5, 'held back for hours, not for good')

    def test_restore_refuses_when_it_could_not_help(self):
        self.run_it()
        kept = self.state_file + '.old'
        os.replace(self.state_file, kept)
        self.assertEqual(self.run_it('restore', kept, FIREBASE_URL=''), 1)
        with open(kept, 'rb') as f:
            partial = {**state.parse(f.read()), 'complete': False}
        with open(kept, 'wb') as f:
            f.write(state.dump(partial))
        before = self.published()
        self.assertEqual(self.run_it('restore', kept), 1)
        self.assertEqual(self.published(), before)

    def test_accepting_writes_a_file_the_database_lost(self):
        self.run_it()
        before = self.published()
        self.world.firebase.update({'dev/v2/files/year/2008': None})
        self.assertEqual(self.run_it(ACCEPT='true'), 0, self.log)
        self.assertEqual(self.published().keys(), before.keys())

    def test_one_very_followed_mapper_being_restricted_does_not_stop_the_site(self):
        for i, user in enumerate(self.world.users.values()):
            user.subs = 15_000 if i == 5 else 50
        self.assertEqual(self.run_it(), 0, self.log)
        self.world.restrict(list(self.world.users)[5])
        self.world.sleep(3 * 86400)
        self.assertEqual(self.run_it(), 0, self.log)

    def test_says_where_it_publishes_or_does_nothing(self):
        os.environ.pop('FIREBASE_NS')
        self.assertEqual(self.run_it(), 1)
        self.assertIn('FIREBASE_NS', self.log)
        self.assertEqual(sum(self.world.counts.values()), 0)

    def test_an_outage_is_reported_only_when_it_lasts(self):
        self.run_it()
        updated, codes = self.world.firebase.get('dev/v2/manifest')['updated'], []
        for _ in range(8):
            self.world.advance(1)
            codes.append(self.run_it(fail=lambda q: 503 if 'osu.ppy.sh' in q.url else None))
        self.assertEqual((codes[0], codes[-1]), (0, 1), codes)
        self.assertLessEqual(self.world.counts['token'], 1 + 8 * 30, 'five failed reads and a last check, five tries each')
        self.assertEqual(self.world.firebase.get('dev/v2/manifest')['updated'], updated, 'old data is not new')
        self.world.advance(1)
        self.assertEqual(self.run_it(), 0, self.log)

    def test_a_new_first_read_that_does_not_end_is_reported(self):
        self.run_it()
        codes = []
        with mock.patch.object(state, 'VERSION', state.VERSION + 1):     # neither saved state can be used
            for _ in range(5):
                self.world.sleep(7 * 3600)
                codes.append(self.run_it(fail=lambda q: 503 if 'osu.ppy.sh' in q.url else None))
            self.assertEqual(codes, [0, 0, 0, 1, 1], self.log)
            self.assertIn('::error::', self.log)
            self.assertEqual(self.run_it(), 0, self.log)

    def test_profiles_that_stay_unreadable_are_reported_and_hold_nothing_back(self):
        self.run_it()
        codes = []
        for _ in range(10):
            self.world.advance(1)
            codes.append(self.run_it(fail=lambda q: 500 if q.kind == 'user' else None))
        self.assertEqual((codes[0], codes[-1]), (0, 1), codes)
        self.assertIn('No profile could be read', self.log)
        self.assertGreater(self.world.firebase.get('dev/v2/manifest')['updated'], self.world._t - 3600)
        self.world.advance(1)
        self.assertEqual(self.run_it(), 0, self.log)

    def test_a_long_silence_asked_by_osu_outlives_the_run(self):
        self.run_it()
        self.world.advance(1)
        self.run_it(fail=lambda q: (429, 7200) if 'osu.ppy.sh' in q.url else None)
        before = self.world.counts.copy()
        self.run_it()
        asked = {k: n - before[k] for k, n in self.world.counts.items() if n - before[k]}
        self.assertEqual([kind for kind in asked if not kind.startswith('firebase')], [], self.log)
        self.world.advance(3)
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertIn('requests in', self.log)

    def test_a_silence_of_days_is_obeyed_and_reported(self):
        self.run_it()
        self.world.advance(1)
        self.assertEqual(self.run_it(fail=lambda q: (429, 3 * 86400) if 'osu.ppy.sh' in q.url else None), 0, self.log)
        before, codes = {k: n for k, n in self.world.counts.items() if 'firebase' not in k}, []
        for _ in range(4):
            self.world.sleep(3 * 3600)
            codes.append(self.run_it())
        self.assertEqual(codes, [0, 1, 1, 1], self.log)
        self.assertIn('::error::', self.log)
        self.assertEqual({k: n for k, n in self.world.counts.items() if 'firebase' not in k}, before, 'nothing was asked')


class NamesTests(unittest.TestCase):
    def test_names_lost_to_a_deletion_come_back_from_the_old_boards(self):
        people = {n: state.person(name) for n, name in ((1, 'DeletedUser_1'), (2, 'DeletedUser_2'), (3, 'Three'))}
        old = {'mappers': {'mappers': [{'osu_id': 1, 'username': 'One'}, {'osu_id': 2, 'username': 'User_2'},
                                       {'osu_id': 3, 'username': 'Older'}]}}
        with contextlib.redirect_stdout(io.StringIO()):
            run.seed.give_names_back({'people': people}, old.get)
        self.assertEqual([people[n]['name'] for n in (1, 2, 3)], ['One', 'DeletedUser_2', 'Three'])


class SeedTests(RunCase):
    def new_world(self):
        world = World(1)
        world.firebase.url, world.firebase.secret = URL, SECRET
        return world

    def test_the_old_data_saves_requests_and_changes_no_figure(self):
        path = os.path.join(os.path.dirname(__file__), 'old_boards.json.gz')
        with gzip.open(path) as f:
            old = json.load(f)['published']
        self.assertEqual(self.run_it(), 0, self.log)
        plain, asked = self.published(), sum(self.world.counts.values())

        self.world = self.new_world()
        os.remove(self.state_file)
        stamp = '2026-12-27T00:00:00+00:00'
        for name in ('mappers', 'leaderboard', 'nomination_index'):
            old[name]['last_scan'] = stamp
        self.world.firebase.update({f'dev/{name}': value for name, value in old.items()})
        self.assertEqual(self.run_it(), 0, self.log)
        self.assertIn('Starting from the old data', self.log)
        self.assertLess(sum(self.world.counts.values()), asked * 0.6)
        found = truth.differences(truth.figures_of_files(plain), truth.figures_of_files(self.published()))
        self.assertEqual([str(f)[:400] for f in found], [])


if __name__ == '__main__':
    unittest.main()
