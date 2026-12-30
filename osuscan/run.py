"""python -m osuscan.run                 one update: read osu!, compute the boards, publish what changed
python -m osuscan.run restore FILE    publish again from a saved state, and go on from there"""
import gzip
import os
import sys
import time

from dotenv import load_dotenv

from . import boards, history, mirror, seed
from . import state as states
from .osu import UPDATE_PER_MINUTE, Osu, Unreadable
from .store import StoreError, connect, nonsense, publish, read_file, read_manifest
from .update import Update

PATIENCE = 120              # seconds for one read, waits included
UPDATE_MINUTES = 55         # an update takes about one, the first of a day half an hour, more after a long silence
FIRST_READ_MINUTES = 300    # GitHub stops a job after 360
COPY_EVERY = 20 * 3600      # how often the state itself is published, as its own backup
SILENT_TOO_LONG = 6 * 3600  # an outage this long, or a refused key, is worth an e-mail from GitHub
WRONG_IF_UNDER = 0.9        # share of the profiles read that must agree with our counts


def load_state(store, manifest):
    """The state this computer kept, else the published copy, else one to start from."""
    local, line = states.load(), (manifest or {}).get('line')
    if local and (line is None or line == local['line'] and local['updated'] >= manifest.get('copied', 0)):
        return local
    # Only "there is no copy" may start over. A copy that cannot be read raises, and the run ends.
    if manifest and 'state' in manifest['files']:
        copy = states.parse(read_file(store, 'state', manifest['files']['state'], timeout=180))
        if copy:
            print('Going on from the published copy of the state.', flush=True)
            return copy
    if local:
        return local
    other = os.environ.get('SEED_NS')
    if other:
        theirs = connect(other)
        copy = read_manifest(theirs)
        if copy and (state := states.parse(read_file(theirs, 'state', copy['files']['state'], timeout=180))):
            print(f'Starting from the state of {other}.', flush=True)
            seed.give_names_back(state, getattr(store, 'get_old', lambda path: None))
            return state
    return seed.from_old_data(getattr(store, 'get_old', lambda path: None))


def share(state, store, manifest, accept=False):
    """Compute and publish. Returns False when the result makes no sense and was kept back."""
    files, totals = boards.build(state)
    if manifest and not accept:
        # Hours spent being refused explain no change, or waiting long enough would do for `accept`.
        since, until = manifest.get('updated', 0), state['updated']
        if state.get('refused', 0) > since:
            until = state['refused']
        if problems := nonsense(manifest['totals'], totals, (until - since) / 3600):
            state['refused'] = until
            states.save(state)
            print('::error::Not published, these changed too much: ' + '; '.join(problems), flush=True)
            return False
    refused, state['refused'] = state.get('refused', 0), 0
    # The site shows when all of it was last up to date, not when we last tried.
    about = {'updated': state['done'].get('everything', state['updated']), 'line': state['line']}
    if not manifest or state['updated'] - manifest.get('copied', 0) > COPY_EVERY or accept:
        files['state'], about['copied'] = states.dump(state), state['updated']
        output('copied', 'yes')
    written, sent = publish(store, files, totals, manifest, again=accept, **about)
    if refused:
        states.save(state)
    print(f'Published {written} of {len(files)} files, {sent / 1e6:.1f} MB.', flush=True)
    if folder := os.environ.get('MIRROR_FOLDER'):
        mirror.write(folder, files, manifest)
        output('mirrored', 'yes')
    return True


def output(name, value):
    """For the steps of the workflow that come after this one."""
    if path := os.environ.get('GITHUB_OUTPUT'):
        with open(path, 'a') as f:
            f.write(f'{name}={value}\n')


def update():
    store = connect(os.environ['FIREBASE_NS'] if os.environ.get('FIREBASE_URL') else '')
    manifest = read_manifest(store)
    state = load_state(store, manifest)
    seed.give_starts(state)
    if (quiet := state['quiet_until'] - time.time()) > 0:
        print(f'osu! asked for silence for another {quiet / 60:.0f} minutes.', flush=True)
        return stands_still(state, time.time())
    osu, started = Osu(UPDATE_PER_MINUTE, PATIENCE), time.monotonic()
    osu.deadline = started + 60 * (UPDATE_MINUTES if state['complete'] else FIRST_READ_MINUTES)
    work = Update(state, osu, save=lambda: states.save(state))
    work.run()
    state['quiet_until'] = int(time.time() + max(0, osu.pacer.held_until - time.monotonic()))
    # Even if nothing gets published below: tomorrow it is too late.
    if (folder := os.environ.get('HISTORY_FOLDER')) and (name := history.write(folder, state)):
        output('history', name)
    states.save(state)

    minutes = (time.monotonic() - started) / 60
    print(f'\n{sum(osu.requests.values())} requests in {minutes:.1f} minutes:')
    for kind, n in osu.requests.most_common():
        print(f'  {kind:<18}{n:>6}{osu.seconds[kind]:>8.0f}s')
    if not state['complete']:
        print('The first read is not over. The site keeps the last good data; the next run goes on.', flush=True)
        if manifest:
            if state['updated'] - manifest.get('updated', 0) <= 24 * 3600:      # it takes about 7 hours
                return 0
            print('::error::Nothing new was published for a day, and the first read is still not over.', flush=True)
            return 1
        print('::error::Nothing is published yet: start this again.', flush=True)
        return 1
    # Without everyone who made it, a new map would be credited to one person only.
    accept, known = os.environ.get('ACCEPT') == 'true', state['done'].get('authors', 0)
    if not accept and 0 < state['updated'] - known < SILENT_TOO_LONG:
        print('Not published yet: some authors could not be read. The next run asks again.', flush=True)
        return 0 if manifest else 1
    wrong = work.compared >= 20 and work.agreed < WRONG_IF_UNDER * work.compared
    if wrong:
        print(f'::error::Only {work.agreed} of {work.compared} profiles agree with our counts.', flush=True)
        if not manifest and not accept:     # there are no totals to compare with yet, this is the only check
            return 1
    if (blind := state['updated'] - max(p['read'] for p in state['people'].values())) > SILENT_TOO_LONG:
        print(f'::error::No profile could be read for {blind / 3600:.0f} hours.', flush=True)
        wrong = True
    if not share(state, store, manifest, accept):
        return 1
    return 1 if stands_still(state, state['updated']) or wrong else 0


def stands_still(state, now):
    """1 when the last whole update is too long ago, whatever the reason, else 0."""
    if (silent := now - state['done'].get('everything', state['line'])) > SILENT_TOO_LONG:
        print(f'::error::No update got to its end for {silent / 3600:.0f} hours.', flush=True)
        return 1
    return 0


def restore(path):
    with open(path, 'rb') as f:
        state = states.parse(f.read())
    if state is None:
        print('This file was written by another version.')
        return 1
    if not state['complete']:
        print('This state is from a first read that was not over: it holds only part of the maps.')
        return 1
    if not os.environ.get('FIREBASE_URL'):
        print('FIREBASE_URL and FIREBASE_SECRET are not set, so there is nothing to restore to.')
        return 1
    store = connect(os.environ['FIREBASE_NS'])
    manifest = read_manifest(store)
    # The file may be from before a year began, and how that year began cannot be read again.
    try:
        newer = states.parse(read_file(store, 'state', manifest['files']['state'], timeout=180))
        state['starts'] |= newer['starts']
    except (StoreError, KeyError, TypeError) as e:
        print(f'::warning::The published state could not be read, so check the starts of the years ({type(e).__name__}).', flush=True)
    seed.give_starts(state)
    print(f"Years whose start is known: {sorted(state['starts'])}", flush=True)
    state['line'] = int(time.time())        # what is kept elsewhere belongs to the past now
    share(state, store, manifest, accept=True)
    states.save(state)
    return 0


def main(arguments):
    load_dotenv()
    try:
        if not arguments:
            return update()
        if len(arguments) == 2 and arguments[0] == 'restore':
            return restore(arguments[1])
    except (StoreError, Unreadable, gzip.BadGzipFile) as e:
        print(f'::error::{e}', flush=True)
        return 1
    except KeyError as e:
        if e.args == ('FIREBASE_NS',):
            print('::error::FIREBASE_NS says where to publish, and it is not set.')
            return 1
        raise
    print(__doc__)
    return 2


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
