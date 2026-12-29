"""Keep a copy of the published data, and put one back.

    python backup.py save backup.json.gz
    python backup.py restore backup.json.gz

Every scan writes over the previous one, so the workflow saves what is live before it starts
and keeps the file with the run ("Artifacts", at the bottom of the run's page on GitHub).
"""
import gzip
import json
import sys

from dotenv import load_dotenv

load_dotenv()

from global_scan import load_from_firebase, save_to_firebase

# The boards go last: they are what tells the site that the rest is there.
PATHS = ['gd_author_index', 'gd_host_guests', 'mapper_years', 'mapper_art', 'mappers',
         'nomination_index', 'bn_years', 'leaderboard']


def save(target):
    data = {path: load_from_firebase(path, strict=True, timeout=120) for path in PATHS}
    data = {path: value for path, value in data.items() if value is not None}
    if not data:
        print("Nothing is published yet, so there is nothing to back up.")
        return True
    with gzip.open(target, 'wt', encoding='utf-8') as f:
        json.dump(data, f, separators=(',', ':'))
    print(f"Backed up {', '.join(data)}.")
    return True


def restore(source):
    with gzip.open(source, 'rt', encoding='utf-8') as f:
        data = json.load(f)
    return all(save_to_firebase(data[path], path=path) for path in PATHS if path in data)


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] not in ('save', 'restore'):
        sys.exit(__doc__)
    sys.exit(0 if {'save': save, 'restore': restore}[sys.argv[1]](sys.argv[2]) else 1)
