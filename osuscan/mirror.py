"""A copy of the files browsers download, as a folder that the workflow puts on GitHub Pages."""
import glob
import gzip
import os

from .store import file_name, pack

BIG = ('mappers', 'nominators', 'duos', 'art', 'titles', 'year')      # the rest is small, or only for the server


def write(folder, files, before):
    """Every big file of this update, and the ones it replaced: pages opened a while ago still ask for those."""
    wanted = {file_name(name, version) for name, version in ((before or {}).get('files') or {}).items()}
    for name, content in files.items():
        if name.partition('/')[0] not in BIG:
            continue
        version, packed = pack(content)
        path = os.path.join(folder, 'data', file_name(name, version))
        wanted.add(file_name(name, version))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'wb') as f:
            f.write(gzip.decompress(packed))        # Pages compresses it again for each browser
    for path in glob.glob(os.path.join(folder, 'data', '**', '*.json'), recursive=True):
        if os.path.relpath(path, os.path.join(folder, 'data')).replace(os.sep, '/') not in wanted:
            os.remove(path)
