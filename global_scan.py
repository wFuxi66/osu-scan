import requests
import time
import os
import json
import concurrent.futures
from collections import defaultdict
from datetime import datetime, timezone

import bn_data
import scan_logic

# Firebase config
FIREBASE_URL = os.environ.get('FIREBASE_URL', '')
FIREBASE_SECRET = os.environ.get('FIREBASE_SECRET', '')
# Set this and a scan writes under its own prefix instead of over the live data, so a
# rehearsal run can be inspected before anything replaces what the site is serving.
FIREBASE_NS = os.environ.get('FIREBASE_NS', '').strip('/')

# ---- Firebase helpers ----

def remote_path(path):
    """Where this data lives in Firebase, namespace included."""
    return f'{FIREBASE_NS}/{path}' if FIREBASE_NS else path


def local_path(path):
    """The offline stand-in. Only the last segment names the file, so a namespaced path
    lands beside its unprefixed twin rather than in a directory that does not exist."""
    return f'{path.rsplit("/", 1)[-1]}_cache.json'


def save_to_firebase(data, path='leaderboard'):
    """Saves data to Firebase Realtime Database."""
    if not FIREBASE_URL or not FIREBASE_SECRET:
        print("Firebase not configured, saving to local file instead")
        with open(local_path(path), 'w') as f:
            json.dump(data, f)
        return True

    path = remote_path(path)
    # Replacing the nomination index is over Firebase's default limit for one write.
    url = f'{FIREBASE_URL}/{path}.json?auth={FIREBASE_SECRET}&writeSizeLimit=unlimited'
    try:
        r = requests.put(url, json=data, timeout=60)
        if not r.ok:
            print(f"Firebase answered {r.status_code}: {' '.join(r.text.split())[:300]}")
        r.raise_for_status()
        print(f"Saved to Firebase at /{path}")
        return True
    except Exception as e:
        print(f"Error saving to Firebase: {e}")
        # Fallback to local file
        with open(local_path(path), 'w') as f:
            json.dump(data, f)
        return False

def load_from_firebase(path='leaderboard', strict=False, timeout=15):
    """Loads data from Firebase Realtime Database.

    None is both an absent path and a failed read; `strict` raises on the second.
    """
    if not FIREBASE_URL:
        # Nested Firebase reads also work against the published offline JSON snapshot.
        parts = path.strip('/').split('/')
        for end in range(len(parts), 0, -1):
            try:
                with open(local_path('/'.join(parts[:end])), 'r') as f:
                    data = json.load(f)
                for key in parts[end:]:
                    data = data[key]
                return data
            except (FileNotFoundError, KeyError, TypeError):
                continue
        return None

    # Use secret for reading too if available
    auth_suffix = f'?auth={FIREBASE_SECRET}' if FIREBASE_SECRET else ''
    url = f'{FIREBASE_URL}/{remote_path(path)}.json{auth_suffix}'
    try:
        r = requests.get(url, timeout=timeout)
        r.raise_for_status()
        data = r.json()
        return data
    except Exception as e:
        print(f"Error loading from Firebase: {e}")
        if strict:
            raise
        return None


def publish_scan_results(result, nomination_index, years=None):
    """Publish the lookup and the yearly boards separately so leaderboard downloads stay small."""
    if not save_to_firebase(nomination_index, path='nomination_index'):
        return False
    if years is not None and not save_to_firebase(years, path='bn_years'):
        return False
    return save_to_firebase(result)

# ---- API Helpers with Rate Limit Resilience ----

def list_looks_truncated(found, known, floor=0.9):
    """Whether a list that should hold `known` entries came back too short to trust.

    Sources go down, and every one of them reports that as an empty list rather than as an
    error. Measured against the last good scan, so there is no fixed number to maintain, and
    disabled entirely when there is nothing to measure against - a first run has to publish.
    """
    return bool(known) and found < known * floor


def build_nomination_index(nominations_by_bn, scanned_at, pages=None):
    """Build a compact, deterministic mapset-to-nominators lookup."""
    nominators_by_set = defaultdict(set)
    for bn_id, sets in nominations_by_bn.items():
        for bset in sets:
            nominators_by_set[bset['id']].add(bn_id)

    return {
        'last_scan': scanned_at,
        'sets': {
            str(set_id): sorted(nominator_ids)
            for set_id, nominator_ids in sorted(nominators_by_set.items())
        },
        'pages': pages or {},
    }


# What counts towards a year. Loved sets are voted in, and a qualified one can still be pulled.
RANKED_STATUS = ('ranked', 'approved')
FIRST_YEAR = 2007   # the year osu! ranked its first mapsets


def published_years(tallied, started_at):
    """Every year the site offers, so an empty one is told apart from one that failed to load."""
    return sorted({str(y) for y in range(FIRST_YEAR, int(started_at[:4]) + 1)} | set(tallied))


def year_rows(tally, names, maps=None):
    """{user: {mode: n}} as board rows, highest first and in a stable order on ties."""
    rows = [{'osu_id': uid, 'username': names.get(uid) or f'Unknown_{uid}', 'by_mode': dict(modes),
             **({'map': maps[uid]} if (maps or {}).get(uid) else {})}
            for uid, modes in tally.items()]
    rows.sort(key=lambda r: (-sum(r['by_mode'].values()), r['username'].lower()))
    return rows


def most_played(sets):
    """[set id, title, artist] of the set whose cover the boards show, explicit ones left out."""
    best = max((s for s in sets if s.get('title') and not s.get('nsfw')),
               key=lambda s: (s.get('play_count') or 0, s['id']), default=None)
    return best and [best['id'], best['title'], best.get('artist') or '']


# Before this, one name on a set is usually all there ever was.
TWO_NOMINATORS_SINCE = '2008'
SET_PAGES_PER_RUN = int(os.environ.get('SET_PAGES_PER_RUN', 4000))


def read_set_pages(sets_by_id, known, pages, token, progress):
    """Look up who nominated the sets we can name fewer than two nominators for.

    A restricted account has no listing to read, and an early nominator can be on none of our
    lists, but the set's own page still names both. `pages` holds the answers of earlier runs,
    {set id: [[user id, name], ...]}, so each set costs one request once.
    """
    short = [sid for sid, s in sets_by_id.items()
             if s.get('status') in RANKED_STATUS and (s.get('ranked_date') or '') >= TWO_NOMINATORS_SINCE
             and len(known[sid]) < 2 and str(sid) not in pages]
    if short:
        progress(f"{len(short)} sets name fewer than two nominators; "
                 f"reading {min(len(short), SET_PAGES_PER_RUN)} of their pages...")
    for sid in sorted(short, reverse=True)[:SET_PAGES_PER_RUN]:
        try:
            page = deep_fetch_set(sid, token) or {}
        except ApiUnavailable as e:
            progress(f"Set pages stopped answering, the rest wait for the next run: {e}")
            break
        names = {u['id']: u.get('username') for u in page.get('related_users') or []}
        pages[str(sid)] = [[n['user_id'], names.get(n['user_id']) or f"User_{n['user_id']}"]
                           for n in page.get('current_nominations') or []] or 0     # Firebase drops empty lists
        time.sleep(REQUEST_GAP)


class ApiUnavailable(Exception):
    """The endpoint could not be read at all.

    Distinct from a 404, which is a real answer meaning "nothing here". Conflating the two
    is how a rate-limited scan ends up looking like a BN who simply nominated nothing.
    """


# osu! answers a burst on these endpoints with a Retry-After measured in half hours. Capping
# the wait at 15s, as this used to, just spends every attempt inside the window and gives up
# still throttled - so the scan reported no nominations for whoever it was reading at the
# time. Waiting the full ask is slower and correct.
MAX_RETRY_AFTER = int(os.environ.get('BN_MAX_RETRY_AFTER', 1800))
# Single-threaded, so a plain gap between requests is the whole rate limiter it needs.
REQUEST_GAP = 60.0 / float(os.environ.get('OSU_RATE_PER_MIN', 60))


def safe_api_get(url, headers, params=None, timeout=15, session=None, max_retries=4):
    """Executes a GET request, waiting out rate limits.

    Returns the response, or None for a 404. Raises ApiUnavailable when the endpoint could
    not be read, so the caller can refuse to treat an unread page as an empty one.
    """
    req_func = session.get if session else requests.get
    current_headers = dict(headers)
    for attempt in range(max_retries):
        try:
            r = req_func(url, headers=current_headers, params=params, timeout=timeout)
            if r.status_code == 429:
                retry_after = min(scan_logic.retry_after_seconds(r.headers.get('Retry-After')), MAX_RETRY_AFTER)
                print(f"[Rate Limited 429] waiting {retry_after}s "
                      f"(attempt {attempt+1}/{max_retries})...", flush=True)
                time.sleep(retry_after)
                continue
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r
        except requests.exceptions.RequestException as e:
            if attempt == max_retries - 1:
                raise ApiUnavailable(f"{url}: {e}") from e
            time.sleep(1 + attempt)
    raise ApiUnavailable(f"{url}: still rate limited after {max_retries} attempts")

def fetch_bn_nominations(osu_id, token, cancel_event=None, session=None):
    """Every set someone nominated, or None for an account osu! hides or has deleted."""
    headers = {
        'X-Requested-With': 'XMLHttpRequest'
    }
    if token:
        headers['Authorization'] = f'Bearer {token}'
        
    all_sets = []
    offset = 0
    limit = 100
    
    while True:
        if cancel_event and cancel_event.is_set():
            return []
        
        params = {'limit': limit, 'offset': offset}
        url = f'https://osu.ppy.sh/users/{osu_id}/beatmapsets/nominated'
        
        # Lets ApiUnavailable through on purpose. Breaking here instead would hand back the
        # pages that happened to load as though they were all of them, and a BN throttled
        # mid-pagination would silently lose the rest of their nominations.
        r = safe_api_get(url, headers=headers, params=params, timeout=15, session=session)
        if r is None:
            return None

        data = r.json()
        if not data:
            break

        all_sets.extend(data)

        if len(data) < limit:
            break

        offset += len(data)
        time.sleep(REQUEST_GAP)

    # A set nominated between two pages pushes the last one of a page onto the next.
    return list({s['id']: s for s in all_sets}.values())

def deep_fetch_set(set_id, token, session=None):
    """Deep-fetches a beatmapset to get current_nominations with rate-limit retry."""
    headers = {'Authorization': f'Bearer {token}'}
    url = f'https://osu.ppy.sh/api/v2/beatmapsets/{set_id}'
    r = safe_api_get(url, headers=headers, timeout=15, session=session)
    if r and r.status_code == 200:
        return r.json()
    return None

def run_global_scan(progress_callback=None, cancel_event=None):
    """
    Main scan function. Always does a full scan.

    Args:
        progress_callback: function(msg) for progress updates
        cancel_event: threading.Event to cancel

    Returns:
        dict with leaderboard data
    """
    def progress(msg):
        print(msg, flush=True)
        if progress_callback:
            progress_callback(msg)
    
    # The yearly boards carry the moment reading began: a scan that runs past midnight on New
    # Year's Eve must not claim to have seen the whole year.
    started_at = datetime.now(timezone.utc).isoformat()

    # 1. Get osu! API token
    progress("Authenticating with osu! API...")
    token = scan_logic.get_token()
    if not token:
        return {'error': 'Failed to authenticate with osu! API'}
    
    # 2. Fetch all BNs
    progress("Fetching BN list from Mapper's Guild...")
    all_bns = bn_data.get_all_bns()

    # Mapper's Guild supplies about two thirds of this list, and both of its fetches answer a
    # refusal with an empty list - so an outage there arrives looking exactly like a community
    # that shrank overnight. Publishing that drops every BN it failed to mention, and every duo
    # they were half of, out of the ladder. Measured against what the last good scan found, so
    # there is no magic number to keep up to date.
    # The index holds the set pages read so far: publishing over it after a failed read would
    # wipe them and cut the total of everyone known only from those pages.
    try:
        previous = load_from_firebase(strict=True) or {}
        previous_index = load_from_firebase('nomination_index', strict=True) or {}
    except Exception:
        msg = "The previous scan could not be read. Previous leaderboard kept; re-run to try again."
        progress(msg)
        return {'error': msg}
    known = previous.get('total_bns_scanned') or 0
    if list_looks_truncated(len(all_bns), known):
        msg = (f"Only {len(all_bns)} nominators listed, against {known} in the last scan - "
               f"one of the sources is down. Previous leaderboard kept; re-run to try again.")
        progress(msg)
        return {'error': msg, 'total_bns': len(all_bns), 'previous_total_bns': known}

    if cancel_event and cancel_event.is_set():
        return {'error': 'Cancelled'}
    
    progress(f"Found {len(all_bns)} BNs. Fetching their nominations...")
    
    # 3. Fetch nominations for every BN with clean, polite pacing
    bn_nomination_sets = {}  # osu_id -> list of set dicts
    sets_by_id = {}
    hidden_bns = set()       # accounts osu! shows no listing for
    unread_bns = []          # BNs the API would not answer for; checked before publishing
    
    session_bns = requests.Session()
    adapter_bns = requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10)
    session_bns.mount('https://', adapter_bns)
    session_bns.mount('http://', adapter_bns)

    def read_listings(bns):
        nonlocal token
        for i, bn in enumerate(bns):
            if cancel_event and cancel_event.is_set():
                return
            if (i + 1) % 50 == 0 or i == 0 or (i + 1) == len(bns):
                progress(f"Fetching nominations: {i + 1}/{len(bns)} BNs...")
            uid = bn['osu_id']
            try:
                sets = fetch_bn_nominations(uid, token, cancel_event, session=session_bns)
            except ApiUnavailable as e:
                # Recorded, not swallowed. A BN whose nominations could not be read is not a BN
                # with no nominations, and the difference decides whether this pass may publish.
                unread_bns.append(uid)
                print(f"Could not read nominations for BN {uid}: {e}", flush=True)
                continue
            if sets is None:
                hidden_bns.add(uid)
            bn_nomination_sets[uid] = sets or []
            sets_by_id.update((s['id'], s) for s in sets or [])
            time.sleep(REQUEST_GAP)
            # Refresh token periodically (every 200 BNs) to keep fresh rate limit buckets
            if (i + 1) % 200 == 0:
                token = scan_logic.get_token() or token

    read_listings(all_bns)

    # Whoever the listings cannot show, the set pages can.
    known_noms = defaultdict(set)
    for uid, sets in bn_nomination_sets.items():
        for s in sets:
            known_noms[s['id']].add(uid)
    pages = dict(previous_index.get('pages') or {})
    read_set_pages(sets_by_id, known_noms, pages, token, progress)
    listed = {bn['osu_id'] for bn in all_bns}
    found = {uid: name for entries in pages.values() for uid, name in entries or () if uid not in listed}
    if found:
        progress(f"Found {len(found)} nominators on set pages that no list has.")
        extra = [{'osu_id': uid, 'username': name, 'modes': [], 'is_current': False}
                 for uid, name in sorted(found.items())]
        all_bns.extend(extra)
        read_listings(extra)
    for sid, entries in pages.items():
        bset = sets_by_id.get(int(sid))
        for uid in {uid for uid, _ in entries or ()} if bset else ():
            if uid in hidden_bns:
                bn_nomination_sets[uid].append(bset)
    total_bns = len(all_bns)
    progress(f"{len(hidden_bns)} nominators have no public listing; set pages name "
             f"{sum(1 for uid in hidden_bns if bn_nomination_sets[uid])} of them.")

    session_bns.close()
    
    progress(f"Found {len(sets_by_id)} unique sets. Building nomination counts...")

    if cancel_event and cancel_event.is_set():
        return {'error': 'Cancelled'}

    # 4. Build per-mode nomination counts and mapset nominator index directly in memory.
    # Build bn_lookup early so mode attribution can use BN's known modes
    bn_lookup = {bn['osu_id']: bn for bn in all_bns}
    # The lists keep whatever name someone nominated under; osu! has the one they use now.
    for uid, name in scan_logic.resolve_users_parallel(list(bn_lookup), token, refresh=True).items():
        if not name.startswith(('User_', 'Unknown_')):
            bn_lookup[uid]['username'] = name

    def attribute_mode(bset, bn_modes):
        """Determine which mode a nomination belongs to for a given BN."""
        eligible = (bset.get('nominations_summary') or {}).get('eligible_main_rulesets') or []
        eligible = ['catch' if m == 'fruits' else m for m in eligible]
        if bn_modes:
            matched = [m for m in bn_modes if m in eligible]
            if matched:
                return matched[0]
        # Not in eligible: an old set, or a nominator who has since changed mode. The set can
        # only have been nominated for a mode it contains.
        present = ['catch' if b.get('mode') == 'fruits' else b.get('mode', 'osu')
                   for b in bset.get('beatmaps') or []]
        for mode in [*bn_modes, *eligible]:
            if mode in present:
                return mode
        return (eligible or present or bn_modes or ['osu'])[0]

    bn_mode_counts = defaultdict(lambda: defaultdict(int))
    set_mode_bns = defaultdict(lambda: defaultdict(list))
    # osu! lists what someone nominated but not when, so a nomination belongs to the year its
    # set ranked in - the same year that set counts for its mapper.
    year_noms = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    year_sets = defaultdict(lambda: defaultdict(list))

    for bn_id, sets in bn_nomination_sets.items():
        bn_modes = bn_lookup.get(bn_id, {}).get('modes', [])
        for bset in sets:
            mode = attribute_mode(bset, bn_modes)
            bn_mode_counts[bn_id][mode] += 1
            if bset.get('status') in RANKED_STATUS and bset.get('ranked_date'):
                year_noms[bset['ranked_date'][:4]][bn_id][mode] += 1
                year_sets[bset['ranked_date'][:4]][bn_id].append(bset)
            if bn_id not in set_mode_bns[bset['id']][mode]:
                set_mode_bns[bset['id']][mode].append(bn_id)

    # 5. Build Iconic BN Duos from in-memory nomination index
    progress(f"Building Iconic BN Duos from {len(set_mode_bns)} unique mapsets...")
    duo_counts = defaultdict(int)

    for set_id, modes_dict in set_mode_bns.items():
        for mode, nominators in modes_dict.items():
            if len(nominators) >= 2:
                for i in range(len(nominators)):
                    for j in range(i + 1, len(nominators)):
                        pair = tuple(sorted([nominators[i], nominators[j]]))
                        duo_key = f"{pair[0]}:{pair[1]}:{mode}"
                        duo_counts[duo_key] += 1

    # 8. Format Top BNs leaderboard
    top_bns = []
    for uid, mode_counts_dict in bn_mode_counts.items():
        bn_info = bn_lookup.get(uid, {'username': f'User_{uid}', 'modes': [], 'is_current': False})
        total = sum(mode_counts_dict.values())
        entry = {
            'osu_id': uid,
            'username': bn_info.get('username', f'User_{uid}'),
            'is_current': bn_info.get('is_current', False),
            'total': total,
            'by_mode': dict(mode_counts_dict),
            'map': most_played(bn_nomination_sets[uid]),
        }
        top_bns.append(entry)
    
    top_bns.sort(key=lambda x: -x['total'])
    
    # 9. Format Iconic BN Duos leaderboard
    duos = []
    for duo_key, count in duo_counts.items():
        parts = duo_key.split(':')
        bn1_id, bn2_id, mode = int(parts[0]), int(parts[1]), parts[2]
        bn1_info = bn_lookup.get(bn1_id, {'username': f'User_{bn1_id}'})
        bn2_info = bn_lookup.get(bn2_id, {'username': f'User_{bn2_id}'})
        
        duos.append({
            'bn1_id': bn1_id,
            'bn1_name': bn1_info.get('username', f'User_{bn1_id}'),
            'bn2_id': bn2_id,
            'bn2_name': bn2_info.get('username', f'User_{bn2_id}'),
            'mode': mode,
            'count': count,
        })
    
    duos.sort(key=lambda x: -x['count'])
    
    scanned_at = datetime.now(timezone.utc).isoformat()
    result = {
        'last_scan': scanned_at,
        'total_bns_scanned': len(listed),
        'total_sets_scanned': len(sets_by_id),
        'top_bns': top_bns,
        'duos': duos,
    }
    nomination_index = build_nomination_index(bn_nomination_sets, scanned_at, pages)
    bn_names = {uid: bn['username'] for uid, bn in bn_lookup.items()}
    bn_years = {'last_scan': started_at, 'years': {
        year: {'last_scan': started_at, 'published': scanned_at, 'noms': year_rows(
            year_noms.get(year, {}), bn_names,
            {uid: most_played(sets) for uid, sets in year_sets.get(year, {}).items()})}
        for year in published_years(year_noms, started_at)}}
    if year_noms:
        # The only sight of these figures for someone without the database credentials.
        latest = max(year_noms)
        progress(f"{latest} noms: " + ', '.join(
            f"{r['username']} {sum(r['by_mode'].values())}"
            for r in bn_years['years'][latest]['noms'][:10]))
    
    # 10. Save to Firebase, but only a pass worth keeping.
    #
    # Every unread BN would publish as one with no nominations, dropping them down the ladder
    # and taking their duo pairings with them. Overwriting a good leaderboard with a
    # rate-limited one is worse than serving yesterday's, so a short pass keeps yesterday's.
    if unread_bns:
        msg = (f"Incomplete scan: {len(unread_bns)} of {total_bns} BNs could not be read "
               f"(the API kept refusing). Previous leaderboard kept; re-run to try again.")
        progress(msg)
        return {'error': msg, 'unread_bns': len(unread_bns), 'total_bns': total_bns}

    progress("Saving results to Firebase...")
    if not publish_scan_results(result, nomination_index, bn_years):
        # The fallback file lands on whatever machine ran the scan, and on a CI runner that
        # machine is about to be deleted. Saying "complete" here is how two hours of work
        # disappear behind a green tick.
        msg = "Scan finished but its results could not all be published."
        progress(msg)
        return {'error': msg}

    progress(f"Scan complete! {len(top_bns)} BNs ranked, {len(duos)} duo pairs found.")
    return result


if __name__ == '__main__':
    # A short source list must never reach Firebase, and a publish that did not happen must
    # never read as a finished scan. Both guards are one `if` each; this is what holds them.
    assert list_looks_truncated(300, 955), 'a third of the list missing is an outage'
    assert not list_looks_truncated(955, 955), 'the same list as last time is fine'
    assert not list_looks_truncated(900, 955), 'nominators do retire; a small drop is normal'
    assert not list_looks_truncated(0, 0), 'a first scan has nothing to measure against'
    assert not list_looks_truncated(1200, 955), 'a growing list is not a truncated one'

    import unittest.mock
    _saved = (FIREBASE_URL, FIREBASE_SECRET)
    globals()['FIREBASE_URL'], globals()['FIREBASE_SECRET'] = 'https://example.invalid', 'secret'
    try:
        with unittest.mock.patch.object(requests, 'put',
                                        side_effect=requests.exceptions.Timeout('down')):
            assert save_to_firebase({'x': 1}, path='selfcheck') is False, \
                'a refused publish must report failure, not fall back in silence'
        with unittest.mock.patch.object(requests, 'put',
                                        return_value=unittest.mock.Mock(status_code=200)):
            assert save_to_firebase({'x': 1}, path='selfcheck') is True
    finally:
        globals()['FIREBASE_URL'], globals()['FIREBASE_SECRET'] = _saved
        if os.path.exists('selfcheck_cache.json'):
            os.remove('selfcheck_cache.json')
    print('global_scan self-check OK')

    from dotenv import load_dotenv
    load_dotenv()
    
    # Quick test: scan only 5 BNs
    import bn_data as bd
    
    print("=== Quick test: scanning 5 BNs ===")
    token = scan_logic.get_token()
    if not token:
        print("Auth failed")
        exit(1)
    
    bns = bd.get_all_bns()[:5]
    
    for bn in bns:
        sets = fetch_bn_nominations(bn['osu_id'], token)
        print(f"{bn['username']}: {len(sets)} nominations")
