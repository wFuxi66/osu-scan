"""Compare a sample of what the scans just published with osu! itself.

A wrong board looks exactly like a right one, so this fails the workflow, and GitHub emails
the owner, when the published figures stop matching the profiles they should agree with.
"""
import random
import sys

from dotenv import load_dotenv

load_dotenv()

import scan_logic
from global_scan import load_from_firebase

TOP, RANDOM = 10, 25
MIN_MATCH = 0.9
# Figures osu! prints. A profile moves while a scan runs, hence the slack.
MAPPER_FIELDS = {'profile_ranked_sets': ('ranked_beatmapset_count', 1),
                 'profile_loved_sets': ('loved_beatmapset_count', 1),
                 'profile_guest_sets': ('guest_beatmapset_count', 1),
                 'profile_mapping_subs': ('mapping_follower_count', 10)}
BN_FIELDS = {'total': ('nominated_beatmapset_count', 2)}


def sample(rows):
    return rows[:TOP] + random.sample(rows[TOP:], min(RANDOM, len(rows[TOP:])))


def compare(rows, fields, read_profile):
    """[(what, checked, matched)] per field, printing every row that is off."""
    checked, off = 0, {ours: 0 for ours in fields}
    for row in rows:
        profile = read_profile(row['osu_id'])
        if profile is None:
            continue
        checked += 1
        for ours, (theirs, slack) in fields.items():
            if abs((row.get(ours) or 0) - (profile.get(theirs) or 0)) > slack:
                off[ours] += 1
                print(f"  {row['username']} ({row['osu_id']}) {ours}: {row.get(ours)} here, "
                      f"{profile.get(theirs)} on osu!", flush=True)
    return [(ours, checked, checked - n) for ours, n in off.items()]


def failures(results):
    return [what for what, checked, matched in results if not checked or matched < checked * MIN_MATCH]


def missing_sets(mappers):
    """Hosted sets osu! counts and our own totals do not (qualified ones included)."""
    return sum(max(0, m['profile_ranked_sets'] + m['profile_loved_sets'] - m['own_sets'])
               for m in mappers if 'profile_ranked_sets' in m)


def main():
    token = scan_logic.get_token()

    def read_profile(uid):
        r = scan_logic.api_get(f'{scan_logic.API_BASE}/users/{uid}', params={'key': 'id'}, timeout=20,
                               headers={'Authorization': f'Bearer {token}'})
        return r.json() if r.status_code == 200 else None

    mappers = (load_from_firebase('mappers') or {}).get('mappers') or []
    bns = (load_from_firebase() or {}).get('top_bns') or []
    results = (compare(sample([m for m in mappers if 'profile_ranked_sets' in m]), MAPPER_FIELDS, read_profile)
               + compare(sample(bns), BN_FIELDS, read_profile))
    for what, checked, matched in results:
        print(f"{what}: {matched} of {checked} match osu!", flush=True)
    print(f"Hosted sets on profiles but not in our totals: {missing_sets(mappers)}", flush=True)
    bad = failures(results)
    if bad:
        print(f"::error::These figures no longer match osu!: {', '.join(bad)}")
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
