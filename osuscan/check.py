"""python -m osuscan.check site  is the site counting the current year, and did it start from nothing?
python -m osuscan.check       compare our totals of a day (history.py) with osu!'s own dump of that day

osu! puts one online most months and deletes it months later. Its totals are kept next to ours, which also marks
the day as compared. Fails, so GitHub sends an e-mail, when the two are too far apart.
"""
import gzip
import json
import re
import subprocess
import sys
import tarfile
from datetime import datetime, timezone

import requests

SITE = 'https://osu-scan.onrender.com'
A_DAY = 1_000_000, 20_000_000        # plays a day adds, all mappers together: about 5 million in 2024 to 2026
DUMPS = 'https://data.ppy.sh/'
# The scores in it differ, the list of maps is the same in every dump. This one is the smallest.
KIND = 'performance_taiko_top_1000.tar.bz2'
MISSING_TOLERATED = 25      # ranked maps we lack
TOTAL_OFF = 0.002           # of all plays: a day adds about 0.02%
FAR_OFF_TOLERATED = 100     # maps with over 1000 plays that differ by more than 10%

TOKEN = re.compile(r"'((?:[^'\\]|\\.)*)'|([^,()']+)|([(),])", re.S)


def rows(sql, wanted):
    """The columns `wanted` of every row of a table written by mysqldump. A row that makes no sense raises."""
    columns = re.findall(r'^  `(\w+)`', sql, re.M)
    at = [columns.index(name) for name in wanted.split(', ')]
    for line in re.findall(r'^INSERT INTO `\w+` VALUES (.*);\r?$', sql, re.M):
        row = []
        for text, bare, mark in TOKEN.findall(line):
            if mark == '(':
                row = []
            elif mark == ')':
                if len(row) != len(columns):
                    raise ValueError(f'a row of {len(row)} values for {len(columns)} columns')
                yield [row[i] for i in at]
            elif not mark and not bare.startswith('_binary'):
                row.append(bare or text)


def read_dump(stream):
    """{'plays': ..., 'favs': ..., 'ranked': [difficulties]} from a dump. Stops once both tables were read."""
    tables = {}
    with tarfile.open(fileobj=stream, mode='r|bz2') as tar:
        for file in tar:
            name = file.name.split('/')[-1]
            if name in ('osu_beatmaps.sql', 'osu_beatmapsets.sql'):
                tables[name] = tar.extractfile(file).read().decode('utf-8', 'replace')
            if len(tables) == 2:
                break
    maps = [[int(n) for n in row] for row in rows(tables['osu_beatmaps.sql'], 'beatmap_id, playcount, approved')]
    return {'plays': {i: plays for i, plays, _ in maps}, 'ranked': [i for i, _, status in maps if status in (1, 2)],
            'favs': {int(i): int(n) for i, n in rows(tables['osu_beatmapsets.sql'], 'beatmapset_id, favourite_count')}}


def problems(ours, theirs):
    """What is wrong with our day, a sentence each. `ours` has text keys, as JSON does."""
    plays = {int(i): n for i, n in ours['plays'].items()}
    both = theirs['plays'].keys() & plays.keys()
    missing = [i for i in theirs['ranked'] if i not in plays]
    mine, real = sum(plays[i] for i in both), sum(theirs['plays'][i] for i in both)
    far = [i for i in both if max(plays[i], theirs['plays'][i]) > 1000 and abs(plays[i] - theirs['plays'][i]) > .1 * theirs['plays'][i]]
    print(f'{len(both)} difficulties compared, {len(missing)} ranked ones missing, {len(far)} far off. '
          f'Plays: {mine:,} here, {real:,} at osu! ({mine / max(real, 1) - 1:+.3%}).', flush=True)
    found = []
    if len(both) < 0.9 * len(theirs['plays']) or len(missing) > MISSING_TOLERATED:
        found.append(f'{len(missing)} ranked difficulties are missing')
    if abs(mine - real) > TOTAL_OFF * real:
        found.append(f'the plays differ by {mine / max(real, 1) - 1:+.2%}')
    if len(far) > FAR_OFF_TOLERATED:
        found.append(f'{len(far)} difficulties are far off, such as {far[:5]}')
    return found


def wrong_year(plays, now):
    """Why `plays`, all of the current year so far, cannot be right, or None."""
    days = (now - datetime(now.year, 1, 1, tzinfo=timezone.utc)).total_seconds() / 86400
    least, most = max(1, A_DAY[0] * (days - 2)), A_DAY[1] * (days + 2)      # it may start or be read late
    print(f'{now.year} has {plays:,} plays after {days:.1f} days.', flush=True)
    return None if least <= plays <= most else f'{now.year} has {plays:,} plays, not between {least:,.0f} and {most:,.0f}'


def site():
    now = datetime.now(timezone.utc)
    answer = requests.get(f'{SITE}/data/year/{now.year}.json', timeout=120)     # it may have to wake up
    plays = sum(sum(row[2]) for row in answer.json()['plays']) if answer.ok else 0
    if problem := wrong_year(plays, now):
        print(f'::error::The year did not start well on the site (answer {answer.status_code}): {problem}.')
        return 1
    return 0


def gh(*args):
    done = subprocess.run(['gh', 'release', *args], capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f'gh release {args[0]}: {done.stderr.strip()[:300]}')
    return done.stdout


def main():
    listed = requests.get(DUMPS, timeout=60)
    listed.raise_for_status()
    days = re.findall(rf'(\d{{4}}_\d\d_\d\d)_{re.escape(KIND)}', listed.text)
    if not days:
        print('::error::data.ppy.sh lists no dump: its page or its names changed.')
        return 1
    day = max(days).replace('_', '-')
    tag, mine, official = f'history-{day[:7]}', f'totals-{day}.json.gz', f'official-{day}.json.gz'
    if tag not in gh('list', '--limit', '1000', '--json', 'tagName'):
        print(f'The newest dump is of {day}, before our first file.')
        return 0
    kept = gh('view', tag, '--json', 'assets', '--jq', '.assets[].name').split()
    if official in kept or mine not in kept:
        print(f'The dump of {day}: ' + ('compared already.' if official in kept else 'no file of ours to compare with.'))
        return 0
    gh('download', tag, '-p', mine, '--clobber')
    with gzip.open(mine, 'rt', encoding='utf-8') as f:
        ours = json.load(f)
    with requests.get(f'{DUMPS}{day.replace("-", "_")}_{KIND}', stream=True, timeout=120) as answer:
        answer.raise_for_status()
        theirs = read_dump(answer.raw)
    found = problems(ours, theirs)
    with gzip.open(official, 'wt', encoding='utf-8') as f:
        json.dump({'day': day, 'plays': theirs['plays'], 'favs': theirs['favs']}, f, separators=(',', ':'))
    gh('upload', tag, official)
    if found:
        print(f'::error::Our totals of {day} do not match osu!: ' + '; '.join(found))
    return 1 if found else 0


if __name__ == '__main__':
    sys.exit(site() if sys.argv[1:] == ['site'] else main())
