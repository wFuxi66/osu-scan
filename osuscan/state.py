"""Everything the update remembers between two runs. The boards are computed from it alone.

It is one file, kept in the Actions cache, with a daily copy next to the published data.
Moments are seconds since 1970; 0 means never.
"""
import gzip
import json
import os
import time
import zlib

from .rules import Map

VERSION = 1     # raising it drops the old state: carry `starts` over, osu! cannot give those again


def file():
    return os.environ.get('STATE_FILE', 'state.json.gz')


def new():
    return {
        'version': VERSION,
        'line': int(time.time()),   # a restored copy starts a new one, and older files are ignored
        'complete': False,      # everything was read once; until then nothing is published
        'updated': 0,           # when the last run began reading
        'sets': {},             # {id: rules.record(...)}, plus 'hidden' (see update.read_page)
        'people': {},           # {id: person()}
        # The search in slices of 50, oldest maps first: [cursor it starts from, the last
        # [ranked date, id] before it, when it was read, 0 (the version before 2026-12-31 needs one)].
        'pages': [[None, ['', 0], 0, 0]],
        'check': [],            # mapsets to read one by one: something about them changed
        'events': [],           # ids of the newest osu! events already handled
        'nominators': [],       # everyone Mapper's Guild ever named
        # {year: {'plays': {difficulty: n}, 'favs': {mapset: n}}} as they were when that year began, see update.new_day.
        # osu! only gives today's figures, so what a year added is one of these taken from the next.
        'starts': {},
        'done': {},             # when each daily or monthly chore was last finished
        'quiet_until': 0,       # osu! asked for silence until then
        'refused': 0,           # since when the results are held back, see run.share
    }


def person(name=''):
    return {
        'name': name, 'named': 0,       # the name, and when osu! last confirmed it
        'read': 0, 'subs': 0,           # when the profile was read, and its mapping subscribers
        'gone': 0,                      # since when osu! shows no profile: restricted or deleted
        # {kind: sets their profile counts and we cannot find}
        'extra': {},
        'modes': [], 'listed': 0,       # as a nominator: usual modes, when their list was read
    }


def dump(state):
    return gzip.compress(json.dumps(state, separators=(',', ':'), ensure_ascii=False).encode(), 6, mtime=0)


def parse(data):
    """The state in `data`, or None when an older layout wrote it. Damaged data raises."""
    state = json.loads(gzip.decompress(data))
    if state.get('version') != VERSION:
        return None
    # JSON only has text keys.
    state['people'] = {int(uid): p for uid, p in state['people'].items()}
    state['sets'] = {int(sid): s for sid, s in state['sets'].items()}
    state['starts'] = {int(year): {kind: {int(i): n for i, n in known.items()} for kind, known in start.items()}
                       for year, start in state.get('starts', {}).items()}
    if seed := state.get('seed'):
        seed.update({part: {int(i): known for i, known in seed[part].items()} for part in seed})
    for s in [*state['sets'].values(), *(seed or {'sets': {}})['sets'].values()]:
        s['maps'] = [Map(*m) for m in s['maps']]
        s['noms'] = {int(uid): modes for uid, modes in s['noms'].items()}
    return state


def save(state):
    """Written beside the old file, then swapped: a crash leaves one or the other, never half."""
    path = file()
    with open(f'{path}.tmp', 'wb') as f:
        f.write(dump(state))
    os.replace(f'{path}.tmp', path)


def load():
    """The saved state, or None when there is none that can be used."""
    try:
        with open(file(), 'rb') as f:
            return parse(f.read())
    except FileNotFoundError:
        return None
    except (OSError, EOFError, zlib.error, ValueError, KeyError, TypeError) as e:
        print(f'The saved state is damaged ({type(e).__name__}).', flush=True)
        return None
