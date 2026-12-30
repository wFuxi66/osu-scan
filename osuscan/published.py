"""What the site knows: the published files, kept in memory and refreshed behind the visitors' backs."""
import gzip
import json
import threading
import time

from .boards import featured_year, shard
from .store import StoreError, Unreachable, read_file, read_manifest

REFRESH_AFTER = 300     # seconds; the data itself changes once an hour
RETRY_AFTER = 30
PATIENCE = 8            # for one read: a visitor is waiting, on one of few threads
QUIET = 10              # after a read that hung nobody asks again for this long


class Published:
    def __init__(self, store):
        self.store = store
        self.manifest = None
        self.files = {}         # {(name, version): (version, gzipped JSON)}
        self.parsed = {}        # {name: (version, content)} for the few the server reads itself
        self.look_again = self.quiet_until = 0.0
        self.refreshing = threading.Lock()
        self.reading = {}       # {name: lock}: visitors of one file wait for one read of it, not for the others

    def current(self):
        """The newest manifest we have. Raises StoreError when there has never been one."""
        if self.manifest is None:
            with self.refreshing:       # the first visitors wait for one read, not one each
                if self.manifest is None and time.monotonic() > self.look_again:
                    self._refresh()
        elif time.monotonic() > self.look_again and self.refreshing.acquire(blocking=False):
            try:
                threading.Thread(target=self._refresh_and_release, daemon=True).start()
            except RuntimeError:        # no memory for a thread just now: the next visitor tries again
                self.refreshing.release()
        if self.manifest is None:
            raise StoreError('nothing published yet')
        return self.manifest

    def _refresh_and_release(self):
        try:
            self._refresh()
        except StoreError as e:         # the last good data stays up
            print(e, flush=True)
        finally:
            self.refreshing.release()

    def _ask(self, read, *args):
        if time.monotonic() < self.quiet_until:
            raise Unreachable('Firebase did not answer a moment ago')
        began = time.monotonic()
        try:
            return read(self.store, *args, timeout=PATIENCE)
        except Unreachable:
            if time.monotonic() - began > 1:        # a quick error keeps nobody waiting
                self.quiet_until = time.monotonic() + QUIET
            raise

    def _refresh(self):
        self.look_again = time.monotonic() + RETRY_AFTER
        manifest = self._ask(read_manifest)
        if manifest is None:
            return
        # The files most visits need are here before anyone is told about them.
        first = self.manifest is None
        for name in () if first else ('home', 'top', 'mappers', 'nominators', f'year/{featured_year()}'):
            if (name, self.manifest['files'].get(name)) in self.files:
                self._read(manifest, name)
        self.manifest = manifest
        self.files = {k: f for k, f in list(self.files.items()) if manifest['files'].get(k[0]) == k[1]}
        self.parsed = {n: f for n, f in list(self.parsed.items()) if manifest['files'].get(n) == f[0]}
        self.look_again = time.monotonic() + REFRESH_AFTER

    def _read(self, manifest, name):
        version = manifest['files'].get(name)
        if version is None:
            raise StoreError(f'{name} was never published')
        known = self.files.get((name, version))
        if not known:
            with self.reading.setdefault(name, threading.Lock()):
                known = self.files.get((name, version))
                if not known:
                    known = self.files[name, version] = version, self._ask(read_file, name, version)
        return known

    def version(self, name):
        return self.current()['files'].get(name)

    def gzipped(self, name):
        """(version, gzipped JSON) of a file. Raises StoreError when it cannot be read."""
        manifest = self.current()
        try:
            return self._read(manifest, name)
        except Unreachable:
            raise
        except StoreError:
            # Our manifest can be older than the last clean-up: look once more, with a new one.
            with self.refreshing:
                self._refresh()
            if self.manifest is manifest or self.manifest['files'].get(name) == manifest['files'].get(name):
                raise
            return self._read(self.manifest, name)

    def content(self, name):
        version, data = self.gzipped(name)
        known = self.parsed.get(name)
        if not known or known[0] != version:
            known = self.parsed[name] = version, json.loads(gzip.decompress(data))
        return known[1]

    def _shard(self, kind, key):
        """Read without keeping the parsed copy: there are many, each needed for one visitor."""
        return json.loads(gzip.decompress(self.gzipped(shard(kind, key))[1]))

    # ---- What the server itself looks up ----

    def person(self, uid):
        """(their mapsets by kind and what osu! counts beyond them, {id: name}, {set id: [title, artist]}) from the last update."""
        file = self._shard('people', uid)
        lists = file['people'].get(str(uid)) or {'hosted': [], 'guest': [], 'nominated': [], 'extra': {}}
        return lists, *({int(i): name for i, name in file.get(kind, {}).items()} for kind in ('names', 'titles'))

    def id_of(self, name):
        return self._shard('ids', name.lower()).get(name.lower())

    def guests_of(self, host):
        """{guest: {mode: [plays, sets, loved plays]}} on one host's sets."""
        return self._shard('guests', host).get(str(host)) or {}
