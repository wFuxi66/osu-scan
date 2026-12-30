# osu!scan

[![Tests](https://github.com/wFuxi66/osu-scan/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/wFuxi66/osu-scan/actions/workflows/tests.yml)
[![Update](https://github.com/wFuxi66/osu-scan/actions/workflows/preprod_scan.yml/badge.svg?branch=main)](https://github.com/wFuxi66/osu-scan/actions/workflows/preprod_scan.yml)

Mapping statistics for [osu!](https://osu.ppy.sh): who maps with whom, who nominates whom, and
rankings of every mapper and nominator.

**https://osu-scan.onrender.com**

![Leaderboards](docs/images/leaderboards.webp)

## Features

- **Scans** of any mapper: their guest mappers, the hosts they guest-mapped for and the nominators of
  their maps. For a nominator, the mappers they nominate most.
- **Leaderboards** by plays, ranked sets, favourites, mapping subscribers and nominations, and of
  nominator duos and trios. All but subscribers can be filtered by game mode.
- **Years**: mapsets ranked, guest difficulties and nominations for each year since 2007, and the plays and
  favourites maps got during each year since 2026.

| Scan | Years |
|---|---|
| ![Result of a scan](docs/images/result.webp) | ![Rankings of 2026](docs/images/years.webp) |

## Running it locally

You need Python 3.12 and an [osu! OAuth application](https://osu.ppy.sh/home/account/edit#oauth).

```sh
git clone https://github.com/wFuxi66/osu-scan.git
cd osu-scan
pip install -r requirements.txt
cp .env.example .env
```

Put your client ID and secret in `.env`, and remove `FIREBASE_URL` and `FIREBASE_SECRET` to keep the data in a
local file. Then fill it and start the site:

```sh
python -m osuscan.run   # the first run reads every ranked map, which takes hours
python app.py           # http://localhost:5000
```

An interrupted first run continues where it stopped. The pages stay empty until it is done.

Run the tests with `python tests/all.py`. They need Node 22 or newer, but no network and no keys.

## How it works

An hourly GitHub Actions job reads what changed on osu!, recomputes the rankings and publishes the
files that differ to Firebase. The website, a Flask app on Render, serves those files and asks osu!
only for what a scan needs on top.

| | |
|---|---|
| `app.py` | The website |
| `osuscan/osu.py` | osu! API client: rate limit and retries |
| `osuscan/update.py` | What the hourly job reads, and how often |
| `osuscan/rules.py` | What counts, for whom, and in which mode |
| `osuscan/boards.py` | Turns the saved state into the published files |
| `osuscan/store.py` | Reads and writes Firebase |
| `osuscan/scan.py` | The scans |

[docs/maintenance.md](docs/maintenance.md) covers how fresh each figure is, the two databases and
restoring a backup.

## License

[MIT](LICENSE). Not affiliated with osu! or ppy Pty Ltd.
