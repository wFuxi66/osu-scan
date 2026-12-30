"""The first state, from what the scans before this version published. Delete once the switch is done,
with `seed` in update.py and state.py, `SEED_NS` in run.py and the workflow, and `get_old` in store.py.

It spares osu! about 14,000 requests: who made each difficulty, who nominated each mapset, and the
profiles. Names are asked again, they were never checked. Nothing here is trusted blindly: every mapset is read again before the first publish, and
a count that differs from the profile is looked into.
"""
import gzip
import json
import os
from datetime import datetime, timezone

from . import state as states
from .rules import Map

OLD_COUNTS = {'ranked': 'profile_ranked_sets', 'loved': 'profile_loved_sets', 'guest': 'profile_guest_sets'}
PROFILES_WERE = 2 * 86400       # how old a profile could be when it was published


# What every map had when a year began, for the years before we wrote it down ourselves (history.py).
# 2024 and 2025: osu!'s own dumps of 1 January, saved by the Internet Archive. They lack about 3% of the loved maps.
# 2026: as read between 31 December 2025 and 13 January 2026 by a public list
# (huggingface.co/datasets/project-riz/osu-beatmaps). 1,169 difficulties it lacks are from one of late December 2025
# (lekdan/osu). Nothing is estimated: a map in neither has no start.
STARTS = {year: os.path.join(os.path.dirname(__file__), f'{year}.json.gz') for year in (2024, 2025, 2026)}


def give_starts(state):
    # Always from the files: states from before 2026-12-30 hold an older, partly estimated start of 2026.
    for year, path in STARTS.items():
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            state['starts'][year] = {kind: {int(i): n for i, n in known.items()} for kind, known in json.load(f).items()}


def give_names_back(state, read):
    """The first updates of 2026-12-29 called deleted accounts DeletedUser_<id>. The old boards still know them."""
    lost = [uid for uid, p in state['people'].items() if p['name'] == f'DeletedUser_{uid}']
    if not lost:
        return
    rows = ((read('mappers') or {}).get('mappers') or []) + ((read('leaderboard') or {}).get('top_bns') or [])
    names = {row['osu_id']: row['username'] for row in rows if not row['username'].startswith(('User_', 'Unknown_'))}
    for uid in lost:
        state['people'][uid]['name'] = names.get(uid) or f'DeletedUser_{uid}'
    print(f'Gave {sum(uid in names for uid in lost)} of {len(lost)} deleted accounts their name back.', flush=True)


def moment(stamp):
    return int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp())


def from_old_data(read):
    """A new state that knows what `read(path)` finds under the old paths, or a blank one."""
    state, board = states.new(), read('mappers')
    if not board:
        return state
    seed = state['seed'] = {'sets': {}, 'counts': {}}
    people = state['people']
    read_at = moment(board['last_scan']) - PROFILES_WERE
    for row in board['mappers']:
        uid, name = row['osu_id'], row['username']
        people[uid] = known = states.person('' if name in (f'User_{uid}', f'Unknown_{uid}') else name)
        if 'profile_mapping_subs' in row:
            known.update(read=read_at, subs=row['profile_mapping_subs'])
            seed['counts'][uid] = {kind: row.get(field, 0) for kind, field in OLD_COUNTS.items()}

    def mapset(sid):
        return seed['sets'].setdefault(int(sid), {'maps': [], 'noms': {}, 'noms_sure': False})

    for host in ((read('gd_author_index') or {}).get('hosts') or {}).values():
        for sid, old in host['sets'].items():
            mapset(sid)['maps'] = [Map(int(bid), 'osu', old['status'], 0, author, updated or '', owners)
                                   for bid, (updated, author, owners) in old['beatmaps'].items()]
    nominations = read('nomination_index')
    if nominations:
        listed = moment(nominations['last_scan'])
        for sid, uids in nominations['sets'].items():
            mapset(sid)['noms'] = dict.fromkeys(uids, '')
        for sid, named in (nominations.get('pages') or {}).items():
            mapset(sid).update(noms={uid: '' for uid, _ in named or ()} | mapset(sid)['noms'], noms_sure=bool(named))
        for row in (read('leaderboard') or {}).get('top_bns') or []:
            uid = row['osu_id']
            people.setdefault(uid, states.person('' if row['username'] == f'User_{uid}' else row['username']))
            people[uid]['listed'] = listed
            state['nominators'].append(uid)
    print(f"Starting from the old data: {len(seed['sets'])} mapsets, {len(people)} people.", flush=True)
    return state
