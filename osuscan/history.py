"""One file a day with every total osu! showed that day. osu! never gives an old one again.

The workflow keeps them for good in the releases `history-<month>`. Each file is whole, so a lost day costs that day only.
"""
import gzip
import json
import os
import time


def totals(sets):
    return {'plays': {m.id: m.plays for s in sets.values() for m in s['maps']},
            'favs': {sid: s['favs'] for sid, s in sets.items()}}


def write(folder, state):
    """The name of the new file, or None when today's was made already."""
    day = state['done'].get('day', 0)
    if day <= state['done'].get('kept', 0):
        return None
    name = time.strftime('totals-%Y-%m-%d.json.gz', time.gmtime(day))
    read = [page[2] for page in state['pages']]
    content = {'day': name[7:17], 'read': [min(read), max(read)], **totals(state['sets'])}
    os.makedirs(folder, exist_ok=True)
    with gzip.open(os.path.join(folder, name), 'wt', encoding='utf-8') as f:
        json.dump(content, f, separators=(',', ':'))
    state['done']['kept'] = day
    return name
