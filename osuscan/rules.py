"""What counts, for whom, and in which mode. Every figure on the site goes through here.

A mapset is kept as a plain dict (see `record`), a difficulty as a `Map`.
"""
from collections import Counter
from typing import NamedTuple

RANKED = ('ranked', 'approved')             # a year counts these, by the UTC date they ranked
BOARDS = RANKED + ('loved',)                # plays and favourites
NOMINATED = RANKED + ('qualified',)         # loved sets are voted in, nobody nominates them
COUNTED = BOARDS + ('qualified',)           # what osu! counts on a profile

# Ties go by this order, so a set never changes column between two updates.
MODES = ('osu', 'taiko', 'catch', 'mania')


class Map(NamedTuple):
    id: int
    mode: str
    status: str         # a loved set can hold difficulties left in the graveyard
    plays: int
    author: int         # the one author every listing gives
    updated: str
    owners: list | None     # everyone credited; None until read

    @property
    def counted(self):
        return self.status not in ('graveyard', 'wip', 'pending')

    @property
    def makers(self):
        return self.owners if self.owners is not None else [self.author] if self.author else []


def tells_name(user, known):
    """Whether `user`, from any osu! answer, says better than the name we `known` what someone is called.

    osu! calls a deleted account DeletedUser_<id>: the name it was known by says more.
    """
    uid, name = user.get('id'), user.get('username')
    return bool(uid and name) and name != '[deleted user]' and (not known or name != f'DeletedUser_{uid}')


def mode_name(name):
    return 'catch' if name == 'fruits' else name or 'osu'


def owners_of(beatmap):
    """Everyone credited with a difficulty, each once, or None when this answer leaves them out."""
    if 'owners' not in beatmap:
        return None
    return (list(dict.fromkeys(o['id'] for o in beatmap['owners'] or []))
            or [beatmap['user_id']] * bool(beatmap['user_id']))


def record(answer, known=None):
    """What we keep of a mapset, from any osu! answer that holds one with its difficulties.

    Listings leave out who else made a difficulty and who nominated the set. Those are carried
    over from `known`, unless the difficulty changed since.
    """
    known = known or {}
    before = {m.id: m for m in known.get('maps', ())}
    maps = []
    for b in answer.get('beatmaps') or []:
        old, owners = before.get(b['id']), owners_of(b)
        if owners is None and old and (old.author, old.updated) == (b['user_id'], b.get('last_updated')):
            owners = old.owners
        maps.append(Map(b['id'], mode_name(b.get('mode')), b.get('status') or answer['status'],
                        b.get('playcount') or 0, b['user_id'], b.get('last_updated') or '', owners))
    bset = {
        'host': answer['user_id'], 'creator': answer.get('creator') or '', 'status': answer['status'],
        'ranked': answer.get('ranked_date') or '', 'updated': answer.get('last_updated') or '',
        'title': answer.get('title') or '', 'artist': answer.get('artist') or '',
        'favs': answer.get('favourite_count') or 0, 'plays': answer.get('play_count') or 0, 'maps': maps,
        # {nominator: the modes they nominated it for, '' when not known}
        'noms': known.get('noms', {}),
        # Whether osu! itself named all of them. A list built the other way round can be short.
        'noms_sure': known.get('noms_sure', False),
    }
    summary = answer.get('nominations_summary') or {}
    if not bset['noms_sure'] and (summary.get('current') or 0) > 2:
        bset['noms_least'] = summary['current']     # 0 on many old sets, so it is only a floor
    eligible = summary.get('eligible_main_rulesets')
    if eligible and len({m.mode for m in maps}) > 1:
        bset['modes'] = [mode_name(m) for m in eligible]
    elif 'modes' in known:
        bset['modes'] = known['modes']
    if 'current_nominations' in answer:
        noms = {n['user_id']: ','.join(mode_name(m) for m in n.get('rulesets') or [])
                for n in answer['current_nominations'] or []}
        # Nothing ranks without nominators: a page that names none forgot them, we need not.
        if noms or answer['status'] not in RANKED:
            bset['noms'] = noms
        bset['noms_sure'] = True
        bset.pop('noms_least', None)
    return bset


def main_mode(counts):
    """The one mode a set counts under: where most of the difficulties are."""
    return max(counts, key=lambda m: (counts[m], -MODES.index(m)))


def credits(bset):
    """{person: the mode this set counts under for them}; the host is `bset['host']`.

    A set counts once for each person. Getting a set ranked makes it the host's even when every
    difficulty on it is someone else's.
    """
    made, everything = {}, Counter()
    host, maps = bset['host'], bset['maps']
    if host and maps and all(m.owners == [host] and m.counted and m.mode == maps[0].mode for m in maps):
        return {host: maps[0].mode}         # most mapsets: one mapper, one mode
    for m in maps:
        if m.counted:
            everything[m.mode] += 1
            for uid in m.makers:
                made.setdefault(uid, Counter())[m.mode] += 1
    if everything and host:
        made.setdefault(host, everything)
    return {uid: main_mode(counts) for uid, counts in made.items()}


def nomination_modes(bset, uid, usual_modes):
    """The modes a nomination may have been for, likeliest first.

    osu! says so on the set's own page. For the sets we only know from a nominator's list it is
    worked out from the modes they usually nominate and the ones the set could be nominated in.
    """
    present = list(dict.fromkeys(m.mode for m in bset['maps']))
    eligible = bset.get('modes') or (present if len(present) == 1 else [])
    if known := bset['noms'][uid]:
        return sorted(known.split(','), key=lambda m: m not in eligible)
    return ([m for m in usual_modes if m in eligible]
            # An old set, or someone who has since changed mode: one guess, a mode the set holds.
            or [m for m in [*usual_modes, *eligible, *present, 'osu'] if m in present or not present][:1])
