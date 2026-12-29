"""The website. It serves what the hourly update published, and runs the scans of the home page."""
import functools
import gzip
import hashlib
import os
import threading
import time
from datetime import datetime, timezone

from dotenv import load_dotenv
from flask import Flask, Response, jsonify, redirect, render_template, request, url_for
from flask_limiter import Limiter

from osuscan.boards import FIRST_YEAR, SHARDS, featured_year, shard
from osuscan.osu import SITE_PER_MINUTE, Busy, NotFound, Osu, Unreadable
from osuscan.published import Published
from osuscan.scan import SCANS, scan
from osuscan.store import StoreError, connect, file_name

load_dotenv()

app = Flask(__name__)
FOREVER = 'public, max-age=31536000, immutable'

published = Published(connect(os.environ.get('NEXT_FIREBASE_NS', 'preprod').strip('/'), only_reads=True))
osu = Osu(SITE_PER_MINUTE, patience=20, queue=3)


def visitor():
    """Who the rate limits count. Render sits behind Cloudflare, which writes this header itself. Without
    it, only the last forwarded address comes from a machine we trust: a visitor can invent the others."""
    if address := request.headers.get('CF-Connecting-IP'):
        return address
    forwarded = request.headers.get('X-Forwarded-For', '')
    return forwarded.split(',')[-1].strip() or request.remote_addr or '127.0.0.1'


limiter = Limiter(key_func=visitor, app=app, storage_uri='memory://',
                  default_limits=['2000 per day', '500 per hour'])


# ---- Pages ----

@functools.cache
def static_file(name):
    """A new address whenever the file changes, so browsers can keep it for good."""
    with open(os.path.join(app.static_folder, name), 'rb') as f:
        return url_for('static', filename=name, v=hashlib.sha256(f.read()).hexdigest()[:8])


# GitHub Pages has a copy of the big files at the same addresses (see osuscan/mirror.py), because the
# free plan of Render allows 5 GB a month. A browser that cannot get one there asks us.
MIRROR = os.environ.get('MIRROR', 'https://wfuxi66.github.io/osu-scan' if 'RENDER' in os.environ else '')


def data(name):
    """The address of a published file, which changes with its content too."""
    try:
        version = published.version(name)
    except StoreError:
        version = None
    return url_for('published_file', address=file_name(name, version) if version else name)


def content(name):
    """What a published file says, or None: a page shows without it."""
    try:
        return published.content(name)
    except StoreError:
        return None


@app.context_processor
def in_templates():
    try:
        updated = datetime.fromtimestamp(published.current()['updated'], timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    except StoreError:
        updated = None
    return {'static_file': static_file, 'data': data, 'updated': updated, 'mirror': MIRROR}


# Only our own scripts, and pictures from osu!: a name that got through as code would do nothing.
POLICY = ("default-src 'self'; script-src 'self' 'inline-speculation-rules'; "
          "style-src 'self' 'unsafe-inline'; img-src 'self' data: https://*.ppy.sh; "
          f"connect-src 'self' {'/'.join(MIRROR.split('/')[:3])}; "
          "object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'self'")


@app.after_request
def headers(response):
    response.headers.setdefault('X-Content-Type-Options', 'nosniff')
    response.headers.setdefault('Content-Security-Policy', POLICY)
    response.headers.setdefault('X-Frame-Options', 'SAMEORIGIN')
    response.headers.setdefault('Referrer-Policy', 'strict-origin-when-cross-origin')
    if request.endpoint == 'static' and 'v' in request.args:
        response.headers['Cache-Control'] = FOREVER
    return response


@app.route('/')
def index():
    return render_template('index.html', home=content('home'))


@app.route('/leaderboard')
def leaderboard():
    """The first rows of the board come with the page; the page fetches the rest."""
    asked = request.args
    # Links shared before the redesign left the board out when it was the nominators.
    board = asked.get('board') or ('bns' if 'mode' in asked or 'loved' in asked else 'mappers')
    top = content('top') or {}
    return render_template('leaderboard.html', top={board: top[board]} if board in top else {},
                           titles=[data(shard('titles', i)) for i in range(SHARDS['titles'])])


@app.route('/years')
def years():
    asked, featured, home = request.args, featured_year(), content('home')
    # The main page's file names the first of each board of this year, so their picture need not wait for the year's.
    known = home and home['year'] == featured and asked.get('year', str(featured)) == str(featured) and 'mode' not in asked
    return render_template('years.html', first_year=FIRST_YEAR, featured=featured,
                           last_year=datetime.now(timezone.utc).year,
                           best=home['boards'].get(asked.get('board', 'ranked')) if known else None)


# The addresses of the redesign's preview, which people shared.
@app.route('/next')
@app.route('/next/<any(leaderboard):page>')
def old_preview(page=''):
    query = request.query_string.decode('utf-8', 'replace')
    return redirect(f'/{page}?{query}' if query else f'/{page}', code=301)


@app.route('/next/results_view/<address>')
def old_preview_result(address):
    return redirect(url_for('results_view', address=address), code=301)


# ---- Published data ----

@app.route('/data/<path:address>')
@limiter.exempt
def published_file(address):
    name, _, asked = address.removesuffix('.json').partition('.')
    known = name.partition('/')[0] in ('home', 'top', 'mappers', 'nominators', 'duos', 'titles', 'year')
    if not known or published.version(name) is None:
        return jsonify(error='No such data'), 404
    version, content = published.gzipped(name)
    response = Response(content, mimetype='application/json', headers={'Vary': 'Accept-Encoding'})
    response.headers['Cache-Control'] = FOREVER if asked == version else 'no-cache'
    response.set_etag(version)
    if 'gzip' in request.headers.get('Accept-Encoding', ''):
        response.headers['Content-Encoding'] = 'gzip'
    else:
        response.set_data(gzip.decompress(content))
    return response.make_conditional(request)


@app.route('/api/host_guests/<int:host>')
@limiter.exempt
def host_guests(host):
    """What every guest mapper made on one host's sets, for the board to leave out."""
    return jsonify(guests=published.guests_of(host))


@app.errorhandler(StoreError)
def data_unavailable(error):
    print(error, flush=True)
    return jsonify(error='The data could not be read just now.'), 503, {'Cache-Control': 'no-store'}


@app.errorhandler(429)
def too_many(error):
    if request.endpoint == 'results_view':      # someone opened a link: a page, not JSON
        return render_template('results.html', unreadable=True), 429
    return jsonify(error='Too many requests from your network. Try again in a few minutes.'), 429


# ---- Scans ----

# A result is remade from its address, so a restart loses nothing and nothing needs deleting.
# Kept for a while only to spare osu! the same question.
KEEP_RESULTS = 1800
KEEP_PARTIAL = 60   # long enough to open the page of it
RESULTS = {}        # {(scan, person's id as text): (until when, result)}
RESULTS_LOCK = threading.Lock()
SCANNING = threading.BoundedSemaphore(4)    # of the server's 8 threads: the pages need the rest
SCAN_SECONDS = 25


def run_scan(mode, typed):
    if not SCANNING.acquire(blocking=False):
        raise Busy('every place is taken')
    try:
        result = scan(osu.within(SCAN_SECONDS), published, mode, typed)
    finally:
        SCANNING.release()
    now = time.monotonic()
    with RESULTS_LOCK:
        for key in [k for k, (until, _) in RESULTS.items() if now > until]:
            del RESULTS[key]
        partial = result['truncated'] or result['unread']
        RESULTS[mode, str(result['id'])] = now + (KEEP_PARTIAL if partial else KEEP_RESULTS), result
    return result


@app.route('/api/start_scan', methods=['POST'])
@limiter.limit('10 per minute')
def start_scan():
    typed, mode = request.form.get('username', '').strip(), request.form.get('mode', 'gd')
    if not typed or mode not in SCANS:
        return jsonify(error='Username required' if not typed else 'No such scan'), 400
    try:
        result = run_scan(mode, typed)
    except NotFound:
        return jsonify(error=f'User {typed} not found'), 404
    except Busy:
        return jsonify(error='Many people are scanning right now. Try again in a minute.'), 503
    except Unreadable as e:
        print(e, flush=True)
        return jsonify(error='osu! is not answering right now. Try again in a minute.'), 503
    return jsonify(result=f"{mode}-{result['id']}")


def kept(address):
    """A result made a moment ago, or None."""
    mode, _, uid = address.rpartition('-')
    until, result = RESULTS.get((mode, uid), (0, None))
    return result if time.monotonic() <= until else None


@app.route('/results_view/<address>')
@limiter.limit('10 per minute', exempt_when=lambda: kept(request.view_args['address']))
def results_view(address):
    mode, _, uid = address.rpartition('-')
    if mode not in SCANS or not uid.isdecimal() or len(uid) > 11:     # an address from before results could be remade
        return render_template('results.html', expired=True), 404
    result = kept(address)
    if not result:
        try:
            result = run_scan(mode, int(uid))
        except NotFound:
            return render_template('results.html', expired=True), 404
        except (Unreadable, StoreError) as e:
            print(e, flush=True)
            return render_template('results.html', unreadable=True), 503
    return render_template('results.html', result=result)


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=int(os.environ.get('PORT', 5000)), threaded=True)
