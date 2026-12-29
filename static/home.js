// The home page: starting a scan, and the winners below it.
const form = $('scanform');
const go = $('go');
const progress = $('progress');
const msg = $('progress-msg');
const alertBox = $('alert');
const KEEP_TRYING = 60000, PAUSE = 3000;        // ms; a restarting server is back well within a minute
let running = null;                             // the AbortController of the scan under way

function idle(text = '') {
    running?.abort();
    running = null;
    alertBox.textContent = text;
    alertBox.hidden = !text;
    progress.hidden = true;
    go.disabled = false;
    go.firstElementChild.textContent = 'Start scan';
}

// The server's answer, waiting for a server that is restarting: that shows as a dropped
// connection, or as an error page that is not ours.
async function ask(body, signal) {
    const giveUp = Date.now() + KEEP_TRYING;
    while (true) {
        let r;
        try {
            r = await fetch('/api/start_scan', { method: 'POST', body, signal });
            return await r.json();
        } catch (e) {
            if (signal.aborted || !navigator.onLine || r && r.status < 502 || Date.now() + PAUSE > giveUp) throw e;
        }
        msg.textContent = 'The server is starting up. Your scan goes on in a moment…';
        await new Promise(done => setTimeout(done, PAUSE));
        signal.throwIfAborted();
    }
}

form.addEventListener('submit', async e => {
    e.preventDefault();
    if (running || !$('who').value.trim()) return;
    alertBox.hidden = true;
    progress.hidden = false;
    msg.textContent = 'Starting…';
    go.disabled = true;
    go.firstElementChild.textContent = 'Scanning…';

    const mine = running = new AbortController();
    try {
        const answer = await ask(new FormData(form), mine.signal);
        if (mine !== running) return;
        if (answer.result) location.href = `/results_view/${answer.result}`;
        else idle(answer.error || 'The scan could not be started.');
    } catch {
        if (mine === running) idle('Could not reach the server. Check your connection and try again.');
    }
});
$('stop').addEventListener('click', () => idle('Scan cancelled.'));
// Back can land on this page exactly as it was left, frozen mid-scan.
addEventListener('pageshow', e => { if (e.persisted) idle(); });

/* ---- the winners ---- */

// A cover each: the big slices get the full picture, the small ones a lighter crop.
const slice = (href, title, r, count, big) => `<a class="slice" href="${href}"><span class="bg">`
    + (big ? artImg(r, 'card', 'loading="lazy"') + sharpImg(r, 'loading="lazy"') : artImg(r, 'cover@2x', 'loading="lazy"'))
    + `</span><span class="in"><span class="title">${title}</span><span>${faces(r)}<span class="name">${rowName(r)}</span>`
    + `<span class="count">${count}</span></span></span></a>`;
const fill = (id, slices) => { $(id).lastElementChild.innerHTML = slices.join(''); $(id).hidden = !slices.length; };

const YEAR = [['ranked', 'Most mapsets ranked', 'mapsets', 'mapped by'],
    ['gds', 'Most guest difficulties', 'guest sets', 'with a guest difficulty by'],
    ['noms', 'Most nominations', 'nominations', 'nominated by']];
const ALL_TIME = { mappers: ['Most played', 'plays'], sets: ['Most ranked sets', 'mapsets'], favs: ['Most favourited', 'favourites'],
    subs: ['Most subscribed', 'subscribers'], bns: ['Top nominators', 'nominations'], duos: ['Nominator duos', 'sets together'] };

// Reading or writing it throws where the browser blocks storage.
const lastArt = { get() { try { return localStorage.getItem('home-art'); } catch { return null; } },
    set(id) { try { localStorage.setItem('home-art', id); } catch { } } };

function winners(d) {
    const boards = YEAR.filter(([k]) => d.boards[k].length);
    $('year').firstElementChild.textContent = isOver(d.year) ? `The best of ${d.year}` : `${d.year} so far`;
    fill('year', boards.map(([k, title, unit]) => slice(`/years?year=${d.year}&board=${k}`, title, d.boards[k][0],
        `<b>${num(d.boards[k][0].v)}</b> ${unit}`, true)));
    fill('all-time', d.all_time.map(r => slice(`/leaderboard?board=${r.board}`, ALL_TIME[r.board][0], r,
        `${compact.format(r.v)} ${ALL_TIME[r.board][1]}`)));

    // A different cover each visit, from the top five of each board of the year.
    const pool = boards.flatMap(([k, , , role]) => d.boards[k].filter(r => r.art).map(r => [r, role]));
    const last = lastArt.get();
    const fresh = pool.filter(([r]) => String(r.art[0]) !== last), from = fresh.length ? fresh : pool;
    if (!from.length) return;
    const [star, role] = from[Math.floor(Math.random() * from.length)];
    lastArt.set(star.art[0]);
    paintScene(star);
    $('credit').innerHTML = `Art from <b>${esc(star.art[1])}</b>, ${role} <b>${rowName(star)}</b>`;
}
if (PAGE.home) winners(PAGE.home);
