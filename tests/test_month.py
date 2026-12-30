"""A month of hourly updates in a world that keeps changing, with runs skipped, killed and refused."""
import random
import unittest
from collections import Counter

import truth
from helpers import Killed, Site, reveal, small


class MonthTests(unittest.TestCase):
    def test_after_a_month_every_figure_is_what_a_full_scan_would_find(self):
        world, chance = small(), random.Random(7)
        hide = reveal(world)
        site = Site(world)
        self.assertEqual(self.wrong(site), [])
        hide()      # what hides after we read it must be kept

        happened, asked = Counter(), []
        for _ in range(30 * 24):
            what = chance.choices(['runs', 'skipped', 'killed', 'refused', 'flaky'], [75, 15, 4, 3, 3])[0]
            happened[what] += 1
            if what == 'skipped':       # GitHub did not start it
                world.advance(1)
                continue
            left = [chance.randrange(1, 12)]

            def fault(request):
                if what == 'refused':
                    return 503
                if what == 'flaky':
                    return chance.choice([503, 429, 'timeout', 'partial', None, None])
                left[0] -= 1
                if what == 'killed' and not left[0]:
                    raise Killed

            try:
                work = site.update(hours=1, fail=fault)
                asked.append(sum(work.osu.requests.values()))
            except Killed:
                pass
        self.assertGreater(min(happened.values()), 5, happened)

        # Promised ages, in hours, with room for the runs that did not happen.
        late, now = 12 * 3600, site.state()['updated']
        self.assertLess(max(now - page[2] for page in site.state()['pages']), 86400 + late)
        self.assertLess(max(now - p['named'] for p in site.state()['people'].values() if not p['gone']), 7 * 86400 + late)
        self.assertLess(max(now - p['read'] for p in site.state()['people'].values()), 30 * 86400 + late)

        # The rarest reads come round once a month. Then nothing at all may differ.
        site.wait(30 * 24, every=24)
        self.assertEqual(self.wrong(site), [])

    def wrong(self, site):
        for uid, p in site.state()['people'].items():       # an account that is gone keeps the last name we read
            user = site.world.users.get(uid)
            if user and (user.deleted or user.restricted) and site.world.names.get(p['name'].lower()) == uid:
                user.name = p['name']
        return truth.differences(truth.figures(truth.boards(site.world)), truth.figures_of_files(site.files()))


if __name__ == '__main__':
    unittest.main()
