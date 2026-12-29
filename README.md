# osu!scan

Analytical tool for osu! mappers to evaluate beatmap and nomination history.

**Live instance:** [https://osu-scan.onrender.com](https://osu-scan.onrender.com)

## Features
- Guest difficulty analysis (for users and hosts)
- Beatmap Nominator activity and history tracking
- Leaderboards:
  - Nominators, by nominations (per mode)
  - Nominator duos, by mapsets nominated together (per mode)
  - Mappers, by all-time difficulty playcount (per mode, loved on/off)
  - Mappers, by mapsets (per mode, loved on/off)
  - Mappers, by favourites on the sets they hosted (per mode, loved on/off)
  - Mappers, by mapping subscribers — no filters: a subscriber follows the
    mapper, not a map
  - On the plays and mapsets boards, leave hosts out: the guest difficulties
    made on their sets stop counting for every guest mapper
- Year rankings: mapsets ranked, guest difficulties and nominations for each year since 2007 (per mode)
- An update every hour that reads only what changed

## Setup
1. Install dependencies: `pip install -r requirements.txt`
2. Configure environment: Create `.env` based on `.env.example`:
   - `OSU_CLIENT_ID` & `OSU_CLIENT_SECRET`: osu! API credentials
   - `FIREBASE_URL` & `FIREBASE_SECRET`: Realtime database
3. Run: `python app.py`

   Without the Firebase keys, everything is kept in `local_data.json`.
4. Tests: `python -m unittest discover tests` (no network, no keys)

## How it works
| File | Job |
|---|---|
| `osuscan/osu.py` | The only client of the osu! API: limits, waits, retries |
| `osuscan/update.py` | The hourly update: what is read, and how often |
| `osuscan/rules.py` | The counting rules: who made a map, in which mode it counts |
| `osuscan/state.py` | Everything the update remembers, in one file |
| `osuscan/boards.py` | The state turned into the files the site shows |
| `osuscan/store.py` | Firebase: many files and a manifest, published in one write |
| `osuscan/run.py` | One update from start to end, and restoring a backup |
| `osuscan/published.py`, `osuscan/scan.py`, `app.py` | The website and its scans |

**The update** (`.github/workflows/preprod_scan.yml`) reads osu!'s list of events, then a small slice
of everything else, so that each part comes round in time: plays within a week (the busiest maps
daily), the 1,000 most followed profiles every two days, everyone within a month, names weekly.
A run that was skipped or cut is made up for by the next one. An empty state makes it read
everything once, which takes hours and publishes nothing before the end.
Every run compares the profiles it reads with our own counts, and fails when over a tenth of them disagree.

**Two databases**: `main` fills `preprod/`, which the live site reads; other branches fill `dev/`.
To see `dev/` locally, set `NEXT_FIREBASE_NS=dev`. The boards are under `v2/` in each.

**Going back**: each day's state is kept for 30 days with the workflow run that made it. Download
it, wait until no update is running, then in PowerShell, with the Firebase keys in `.env`:
`$env:FIREBASE_NS = 'preprod'; python -m osuscan.run restore state.json.gz`

## Technical Stack
Python, Flask, osu! API v2, Firebase Realtime Database, GitHub Actions, Render.
