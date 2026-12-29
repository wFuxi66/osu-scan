"""Who has which mapsets, the way an osu! profile lists them."""
from .rules import COUNTED, NOMINATED, credits

KINDS = ('ranked', 'loved', 'guest', 'nominated')


def holdings(sets):
    """{person: {kind: [mapset ids]}}. Like osu!, `ranked` holds the qualified ones too."""
    people = {}

    def give(uid, kind, sid):
        people.setdefault(uid, {k: [] for k in KINDS})[kind].append(sid)

    for sid, bset in sets.items():
        if bset['status'] not in COUNTED:
            continue
        for uid in credits(bset):
            give(uid, 'guest' if uid != bset['host'] else 'loved' if bset['status'] == 'loved' else 'ranked', sid)
        if bset['status'] in NOMINATED:
            for uid in bset['noms']:
                give(uid, 'nominated', sid)
    return people
