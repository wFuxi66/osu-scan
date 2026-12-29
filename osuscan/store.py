"""The published data: many small files and one manifest that says which of them are current.

A file is stored under the hash of its content and never changes. A publish sends the files that
are new and the manifest in one Firebase write, which lands whole or not at all. So a reader that
follows a manifest never sees two updates mixed.
"""
import base64
import gzip
import hashlib
import json
import os
import threading

import requests

CHUNK = 4_000_000       # Firebase refuses a text over 10 MB


class StoreError(Exception):
    """The database did not do what was asked. Its message never holds the secret in the URL."""


class Unreachable(StoreError):
    """No answer, or an error: asking again at once would only wait again."""


class Firebase:
    def __init__(self, url, secret, namespace):
        self.old_url = f'{url.rstrip("/")}/{namespace}'       # where the versions before this one wrote
        self.url, self.secret = f'{self.old_url}/v2', secret
        self.session = requests.Session()

    def _send(self, method, path, timeout, base=None, **kwargs):
        # Else it sends all of it back, and refuses a write over its default size limit.
        options = {'print': 'silent', 'writeSizeLimit': 'unlimited'} if method == 'PATCH' else {}
        try:
            answer = self.session.request(method, f'{base or self.url}{path}.json', timeout=timeout,
                                          params={'auth': self.secret or None, **options}, **kwargs)
        except requests.RequestException as e:
            raise Unreachable(f'Firebase, {method} {path or "/"}: {type(e).__name__}') from None
        if answer.status_code not in (200, 204):
            raise Unreachable(f'Firebase, {method} {path or "/"}: answer {answer.status_code} '
                              f'{answer.text[:300]}')
        return answer

    def get(self, path, timeout=15):
        try:
            return self._send('GET', f'/{path}', timeout).json()
        except ValueError:
            raise StoreError(f'Firebase, GET {path}: not JSON') from None

    def get_old(self, path):
        return self._send('GET', f'/{path}', 180, base=self.old_url).json()

    def patch(self, changes):
        """All of `changes`, {path: value or None to delete}, or none of them."""
        self._send('PATCH', '', 180, data=json.dumps(changes, separators=(',', ':')))


class LocalFile:
    """Stands in for Firebase on a computer without its keys."""

    def __init__(self, path):
        self.path, self.lock = path, threading.Lock()

    def _all(self):
        try:
            with open(self.path, encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            return {}

    def get(self, path, timeout=None):
        return self._all().get(path)

    def patch(self, changes):
        with self.lock:
            data = {k: v for k, v in (self._all() | changes).items() if v is not None}
            with open(f'{self.path}.tmp', 'w', encoding='utf-8') as f:
                json.dump(data, f)
            os.replace(f'{self.path}.tmp', self.path)


def connect(namespace, only_reads=False):
    url, secret = os.environ.get('FIREBASE_URL'), os.environ.get('FIREBASE_SECRET')
    if url and (secret or only_reads):       # the database is open for reading
        return Firebase(url, secret, namespace)
    if url:
        raise StoreError('FIREBASE_URL is set and FIREBASE_SECRET is not.')
    return LocalFile(os.environ.get('LOCAL_DATA', 'local_data.json'))


def pack(content):
    """(hash, gzipped JSON). The same content always gives the same bytes."""
    if not isinstance(content, bytes):
        content = gzip.compress(json.dumps(content, separators=(',', ':'), ensure_ascii=False).encode(), 9, mtime=0)
    return hashlib.sha256(content).hexdigest()[:12], content


def file_name(name, version):
    return f'{name}.{version}.json'


def read_manifest(store, timeout=15):
    """{'files': {name: hash}, 'totals': {...}, 'updated': seconds...}, or None before the first one."""
    manifest = store.get('manifest', timeout)
    if manifest:
        # Firebase drops empty objects, and cannot hold a slash in a key.
        manifest = {'totals': {}, **manifest, 'files': dict(manifest['files'])}
    return manifest


def read_file(store, name, version, timeout=15):
    """The gzipped JSON of one file. A missing one raises: an absent file is never an empty one."""
    chunks = store.get(f'files/{name}/{version}', timeout)
    if not chunks:
        raise StoreError(f'{name} {version} is not there')
    content = base64.b64decode(''.join(chunks))
    if pack(content)[0] != version:
        raise StoreError(f'{name} {version} is damaged')
    return content


def publish(store, files, totals, before, again=False, **about):
    """Write what changed since the manifest `before`. `about` goes in the manifest as it is.

    `again` also writes what did not change, in case the database lost some of it.
    Returns (files written, bytes sent).
    """
    before = before or {'files': [], 'old': []}
    packed = {name: pack(content) for name, content in files.items()}
    current = dict(before['files'])
    changed = {name: p for name, p in packed.items() if again or current.get(name) != p[0]}
    replaced = [f'{name}/{current[name]}' for name, p in changed.items() if current.get(name, p[0]) != p[0]]

    writes = {f'files/{name}/{version}': split(content) for name, (version, content) in changed.items()}
    # Replaced files stay for one more update: the site may still be reading them.
    alive = {f'{name}/{version}' for name, version in (current | {n: p[0] for n, p in packed.items()}).items()}
    writes |= {f'files/{path}': None for path in before.get('old', []) if path not in alive}
    writes['manifest'] = {
        **{k: v for k, v in before.items() if k not in ('files', 'old')}, **about, 'totals': totals, 'old': replaced,
        'files': sorted((current | {name: p[0] for name, p in packed.items()}).items()),
    }
    store.patch(writes)
    return len(changed), sum(len(content) for _, content in changed.values())


def split(content):
    text = base64.b64encode(content).decode()
    return [text[i:i + CHUNK] for i in range(0, len(text), CHUNK)]


def nonsense(before, now, hours):
    """The totals that moved further than they can in that time, a sentence each."""
    problems = []
    for name, old in before.items():
        new = now.get(name, 0)
        # Little ever leaves. New maps and plays come in steadily, more after a long silence.
        least = old * (0.995 - 0.0002 * hours) - 20
        most = old * (1.02 + 0.002 * hours) + 40 + 5 * hours
        if not least <= new <= most:
            problems.append(f'{name}: {old:,} before, {new:,} now')
    return problems
