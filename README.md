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
- Scheduled scans feeding the leaderboards twice a day, each followed by a comparison of a sample of mappers with their osu! profiles (`check_accuracy.py`)
- Multi-threaded processing, rate-limiting pacing, and shared result caching

## Setup
1. Install dependencies: `pip install -r requirements.txt`
2. Configure environment: Create `.env` based on `.env.example`:
   - `OSU_CLIENT_ID` & `OSU_CLIENT_SECRET`: osu! API credentials
   - `FIREBASE_URL` & `FIREBASE_SECRET`: Realtime database
3. Run: `python app.py`

## Technical Stack
Python, Flask, Concurrent Futures, osu! API v2, Firebase Realtime Database.
