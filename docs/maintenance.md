# Maintenance

## Updates

`preprod_scan.yml` ("Update") runs one update. When it ends, it starts `next_update.yml`, which waits
in the `hourly` environment and then starts the next one. GitHub's own schedule skips most of its
runs, so it is only there to restart the chain.

- **Change the pause:** Settings > Environments > hourly > Wait timer.
- **Stop the updates:** disable the "Update" workflow.
- **Start them again:** enable it and run it once on `main`.

| Read | How often |
|---|---|
| New, changed and removed maps | every update |
| Plays and favourites | daily, after midnight UTC |
| Subscribers | top 1,000 every 2 days, the rest monthly |
| Names | weekly |
| Full nomination lists, maps taken down | monthly |

A skipped or interrupted update is made up for by the next one. Each update compares the profiles it
reads with our own counts, and fails if more than one in ten disagree. Totals that change too much are
not published; after reading why in the log, run the workflow with `accept`. That is also needed when the
cause is gone but nothing was published for several days: by then ordinary growth is too much as well.

## Plays and favourites of a year

osu! only gives today's totals. The first update of a year reads every map, then writes them all down in the state
(`starts`), and a year's figures are the difference between two of those. **A lost start cannot be read again.** `restore` keeps the ones the
published state has; its log lists the years it knows. Raising `VERSION` in `osuscan/state.py` would drop them.

The starts of 2024, 2025 and 2026 are `osuscan/<year>.json.gz`, made from public lists (see `osuscan/seed.py`) and put
back at every update, so changing a file changes the site. To add an earlier year,
add its file to `STARTS` there and lower `COUNTED_SINCE` in `static/years.js`.

## The totals of every day

After midnight UTC, the first update reads every map and writes all totals to one file (`osuscan/history.py`). The job
`history` of the workflow adds it to the release `history-<month>` on GitHub, where it stays for good. It is about
1.6 MB a day. The file also says when the first and the last map were read. Plays made between two days are the
difference between their files. If the job fails, the file is in the artifacts of that
run for 90 days, and the daily backup of the state has the same totals for 30.

Once a day, `check_history.yml` fails, and GitHub sends an e-mail, when yesterday's file is missing, or when
the site has far too few or too many plays for the current year, as after a bad New Year. When osu! puts a new
dump on data.ppy.sh, it also compares it with our file of that day (`osuscan/check.py`) and keeps osu!'s totals beside
ours as `official-<day>.json.gz`.

## Checking the layout

After changing a page, `node tests/layout.js http://127.0.0.1:5000` opens every page at ten screen sizes
and lists what overlaps, sticks out or is too small to tap. Add a folder to also get pictures.

## The big files

Render's free plan includes 5 GB of traffic a month, so each update also puts the files browsers load on
GitHub Pages (`osuscan/mirror.py`). A page that cannot get one there asks the site instead. To stop using
the copy, set `MIRROR` to nothing in Render.

## Databases

`main` writes to `preprod/`, which the live site reads (the name is historical). Other branches write
to `dev/`. Set `NEXT_FIREBASE_NS=dev` to look at `dev/` locally.

## Restoring a backup

One state a day is kept for 30 days, as an artifact of the workflow run that made it.

1. Disable the "Update" workflow and wait until no update is running.
2. Download the artifact and unzip `state.json.gz`.
3. With the Firebase keys in `.env`, run in PowerShell:

   ```powershell
   $env:FIREBASE_NS = 'preprod'; python -m osuscan.run restore state.json.gz
   ```

4. Enable the workflow and run it once on `main`.
