"""Mapper's Guild, a community site that lists nominators past and present."""
import requests

URL = 'https://bn.mappersguild.com/api/users'


def modes_of(user):
    """The modes they nominate, or used to: a former nominator only has a history."""
    for entries in (user.get('modesInfo'), user.get('history')):
        modes = [e.get('mode') for e in entries or [] if e.get('mode') not in (None, '', 'none')]
        if modes:
            return list(dict.fromkeys(modes))
    return []


def nominators():
    """[(id, name, modes)], current ones first, or None when the site does not answer."""
    found = {}
    try:
        for page in ('relevantInfo', 'loadPreviousBnAndNat'):
            answer = requests.get(f'{URL}/{page}', timeout=30)
            answer.raise_for_status()
            for user in answer.json()['users']:
                uid = int(user['osuId'])
                found.setdefault(uid, (uid, user['username'], modes_of(user)))
    except (requests.RequestException, ValueError, KeyError, TypeError, AttributeError) as e:     # or nonsense
        print(f"Mapper's Guild did not answer ({type(e).__name__}); its list stays as it was.", flush=True)
        return None
    return list(found.values())
