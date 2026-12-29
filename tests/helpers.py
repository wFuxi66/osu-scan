"""One update against the fake osu!, the way the workflow runs it."""
import contextlib
import io
import os
import sys
import time

sys.path[:0] = [os.path.dirname(os.path.dirname(os.path.abspath(__file__))), os.path.dirname(os.path.abspath(__file__))]
os.environ.update(OSU_CLIENT_ID='1', OSU_CLIENT_SECRET='osu-secret')

from fake_osu import World  # noqa: E402
from osuscan import boards, state  # noqa: E402
from osuscan.osu import UPDATE_PER_MINUTE, Osu  # noqa: E402
from osuscan.update import Update  # noqa: E402


class Killed(BaseException):
    """The runner died: nothing catches this."""


class Site:
    """A world, and what we remember of it between two runs."""

    def __init__(self, world, read=True):
        self.world, self.saved = world, state.dump(state.new())
        self.log = ''
        if read:
            self.update()
            assert self.state()['complete'], self.log

    def state(self):
        return state.parse(self.saved)

    def update(self, hours=0, fail=None):
        """Let `hours` pass, then run once. `fail` may break any request of that run."""
        if hours:
            self.world.advance(hours)
        remembered = self.state()
        osu = Osu(UPDATE_PER_MINUTE, 120)
        out = io.StringIO()
        self.world.fail(fail)
        try:
            with self.world.installed(), contextlib.redirect_stdout(out):
                osu.deadline = time.monotonic() + (1200 if remembered['complete'] else 1e6)
                work = Update(remembered, osu, save=lambda: setattr(self, 'saved', state.dump(remembered)))
                work.run()
        finally:
            self.world.fail(None)
            self.log = out.getvalue()
        return work

    def wait(self, hours, every=6):
        """Updates while nothing happens in the world."""
        for _ in range(0, hours, every):
            self.world.sleep(every * 3600)
            self.update()

    def files(self):
        return boards.build(self.state())[0]


def small(seed=1):
    return World(seed, users=60, sets=200)


def reveal(world):
    """Undo what was hidden before anyone could look: no scan can find that. Returns how to hide it again."""
    hidden = [u.id for u in world.users.values() if u.restricted]
    taken = [s.id for s in world.sets.values() if s.taken]
    for uid in hidden:
        world.unrestrict(uid)
    for sid in taken:
        world.take_down(sid, False)

    def hide():
        for uid in hidden:
            world.restrict(uid)
        for sid in taken:
            world.take_down(sid)
    return hide
