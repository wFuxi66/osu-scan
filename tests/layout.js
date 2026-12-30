// Opens every page in Chrome at phone, tablet and computer sizes, and lists what covers something
// else, sticks out, is cut off or is too small to tap. Takes about a minute.
//   node tests/layout.js [address of the site] [folder for the pictures]
// Node 22 or newer. Set CHROME when Chrome is not in its usual place.
const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

const SITE = process.argv[2] || 'http://127.0.0.1:5000';
const PICTURES = process.argv[3];
const CHROME = process.env.CHROME || {
    win32: 'C:/Program Files/Google/Chrome/Application/chrome.exe',
    darwin: '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
}[process.platform] || 'google-chrome';
const PORT = 9400 + Math.floor(Math.random() * 400);
const TABS = 5;

const SIZES = [[360, 640], [390, 844], [844, 390], [768, 1024], [1024, 768], [1200, 800], [1280, 720], [1440, 900], [1920, 1080], [2560, 1440]];
const END = `for (const e of [document.scrollingElement, document.querySelector('#carousel')]) if (e) e.scrollTop = 1e9`;
const MIDDLE = `for (const e of [document.scrollingElement, document.querySelector('#carousel')]) if (e) e.scrollTop = 2500`;
const type = text => `const q = document.querySelector('#q'); q.focus({ preventScroll: true }); q.value = '${text}'; q.dispatchEvent(new Event('input'))`;
const STATES = {
    'plays-last': ['/leaderboard', `Stage.pick(Stage.rows.length - 1)`],
    'home': ['/'],
    'home-end': ['/', END],
    'plays': ['/leaderboard'],
    'plays-middle': ['/leaderboard', MIDDLE],
    'plays-search': ['/leaderboard', type('so')],
    // A filter used while far down the list.
    'plays-filter': ['/leaderboard', `${MIDDLE}; document.querySelector('#loved button').click()`],
    'plays-nobody': ['/leaderboard', type('zzzzqq')],
    'plays-notes': ['/leaderboard', `document.querySelector('#open-notes').click()`],
    'plays-leave-out': ['/leaderboard', `document.querySelector('#open-leave-out').click()`],
    'subscribers-end': ['/leaderboard?board=subs', END],
    'nominators': ['/leaderboard?board=bns'],
    'duos': ['/leaderboard?board=duos'],
    'duos-end': ['/leaderboard?board=duos', END],
    'duos-only-two': ['/leaderboard?board=duos&group=two'],
    'trios': ['/leaderboard?board=duos&group=trios'],
    'trios-middle': ['/leaderboard?board=duos&group=trios', MIDDLE],
    'years': ['/years'],
    'years-end': ['/years', END],
    'year-2007': ['/years?year=2007'],
    'year-plays': ['/years?year=2026&board=plays'],
    'year-favs': ['/years?year=2026&board=favs'],
    'result': ['/results_view/gd-4452992'],
    'result-end': ['/results_view/gd-4452992', END],
    'expired': ['/results_view/none-1'],
};

// Runs in the page.
function look() {
    const found = new Set(), phone = innerWidth < 1200;
    const box = e => e.getBoundingClientRect();
    const seen = e => {
        const r = box(e), s = getComputedStyle(e);
        return r.width > 1 && r.height > 1 && s.visibility !== 'hidden' && Number(s.opacity) > 0
            && r.bottom > 0 && r.top < innerHeight && r.right > 0 && r.left < innerWidth && !e.closest('.unseen');
    };
    const name = e => `${e.id ? `#${e.id}` : e.className || e.tagName.toLowerCase()} "${(e.innerText || e.placeholder || '').trim().replace(/\s+/g, ' ').slice(0, 24)}"`;
    const page = document.querySelector('dialog[open]') || document;
    const all = selector => [...page.querySelectorAll(selector)].filter(seen);

    for (const e of document.querySelectorAll('main *')) {
        if (e.offsetHeight > innerHeight * 3 && getComputedStyle(e).filter !== 'none') found.add(`a blur this tall makes a phone lag: ${name(e)}`);
        if (e.tagName === 'IMG' && e.offsetHeight > innerHeight * 3) found.add('a picture as tall as the list makes a phone lag');
    }
    if (document.documentElement.scrollWidth > innerWidth + 1) found.add('the page scrolls sideways');
    for (const e of all('a, button, input:not([type=radio]), label')) {
        const r = box(e);
        if (phone && !e.closest('p') && Math.min(r.width, r.height) < 24) found.add(`too small to tap: ${name(e)}`);
    }
    for (const over of all('.jump, .to-row')) {
        const a = box(over);
        for (const e of all('footer a, footer span, .timeline button, .mega, .stats-row b, .search, .seg')) {
            const b = box(e);
            if (a.left < b.right - 2 && a.right > b.left + 2 && a.top < b.bottom - 2 && a.bottom > b.top + 2) found.add(`${name(over)} covers ${name(e)}`);
        }
    }
    for (const e of all('h1, h2, p, b, small, .mega, .value, .rank, .sub, .count')) {
        const r = box(e);
        if (e.innerText.trim() && !e.closest('.slant, .timeline') && (r.left < -2 || r.right > innerWidth + 2)) found.add(`off the screen: ${name(e)}`);
    }
    const list = document.querySelector('#carousel') && box(document.querySelector('#carousel'));
    for (const e of all('.panel .who')) {
        const middle = box(e).top + box(e).height / 2;
        if (!phone && (middle < list.top + list.height * .1 || middle > list.top + list.height * .9)) continue;      // fading out
        if (e.clientWidth < 76 && e.scrollWidth > e.clientWidth) found.add(`no room for the name: ${name(e)}`);
    }
    for (const e of all('.panel .who')) {
        const text = document.createRange();
        text.selectNodeContents(e);
        if (Math.min(box(text).right, box(e).right) > box(e.parentNode.querySelector('.value')).left) found.add(`runs into the figure: ${name(e)}`);
    }
    if (all('.panel .bg').some(e => getComputedStyle(e, '::after').content !== 'none')) found.add('a layer over the picture of a row: Edge shows a light line around it');
    // Drawn past its left edge, a row loses its slant and its round corners.
    if (!phone) for (const e of all('.panel')) if (box(e).left < list.left && box(e).bottom > list.top && box(e).top < list.bottom) found.add(`cut off by the list: ${name(e)}`);
    for (const e of all('.seg button[aria-pressed=true]')) if (box(e).height < box(e.parentNode).height - 1) found.add(`does not fill its bar: ${name(e)}`);
    for (const e of all('.slant [aria-pressed=true]')) if (box(e).left < 0 || box(e).right > innerWidth) found.add(`open board out of view: ${name(e)}`);
    if (page.querySelector('.slant [aria-pressed=true]') && !all('.slant [aria-pressed=true]').length && scrollY < 100) found.add('open board out of view');
    const [head, info] = document.querySelector('.left')?.children || [];
    if (info?.innerText && box(info).top < box(head).bottom) found.add('the name runs into the boards above it');
    if (document.activeElement?.id === 'q' && !all('.panel[data-i="0"], .none').length) found.add('the first person the search found is not in view');
    return [...found];
}

const sleep = ms => new Promise(done => setTimeout(done, ms));

async function openTab() {
    const tab = await (await fetch(`http://127.0.0.1:${PORT}/json/new?about:blank`, { method: 'PUT' })).json();
    const socket = new WebSocket(tab.webSocketDebuggerUrl), waiting = {}, errors = [];
    await new Promise(done => socket.onopen = done);
    let id = 0;
    socket.onmessage = ({ data }) => {
        const m = JSON.parse(data);
        if (m.id) waiting[m.id](m.result);
        else if (m.method === 'Runtime.exceptionThrown') errors.push(`script error: ${m.params.exceptionDetails.exception?.description?.split('\n')[0]}`);
    };
    const send = (method, params = {}) => new Promise(done => { waiting[++id] = done; socket.send(JSON.stringify({ id, method, params })); });
    const run = async expression => (await send('Runtime.evaluate', { expression, returnByValue: true })).result?.value;
    await send('Runtime.enable');
    await send('Emulation.setFocusEmulationEnabled', { enabled: true });     // else :focus never applies
    return { send, run, errors };
}

async function check({ send, run, errors }, [width, height], state) {
    const [address, action] = STATES[state];
    errors.length = 0;
    await send('Emulation.setDeviceMetricsOverride', { width, height, deviceScaleFactor: 1, mobile: width < 1200 });
    await send('Page.navigate', { url: SITE + address });
    for (let i = 0; i < 60; i++) {
        await sleep(100);
        if (await run(`document.readyState === 'complete' && (!document.querySelector('#carousel') || !!document.querySelector('.panel, .none'))`)) break;
    }
    await sleep(500);
    // Twice: the first time the page is still growing.
    for (let i = 0; action && i < (action === END ? 2 : 1); i++) { await run(`{ ${action} }`); await sleep(600); }
    const found = await run(`(${look})()`) || ['no answer'];
    if (PICTURES) {
        const { data } = await send('Page.captureScreenshot', { format: 'jpeg', quality: 70 });
        fs.writeFileSync(path.join(PICTURES, `${state}-${width}x${height}.jpg`), Buffer.from(data, 'base64'));
    }
    return [...found, ...errors].map(what => `${width}x${height} ${state}: ${what}`);
}

// Boards open on their first place, until the visitor chooses somebody.
async function checkFollowing({ send, run }) {
    await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });
    await send('Page.navigate', { url: `${SITE}/years?year=2020` });
    await sleep(2500);
    const after = async action => { await run(`{ ${action} }`); await sleep(1500); return run('({ place: Stage.rows.indexOf(Stage.picked), id: Stage.picked.id })'); };
    const first = await after(''), next = await after('goTo(2021)');
    const other = await after(`Stage.pick(Stage.rows.findIndex((r, i) => i > 5 && loaded[2020].ranked.some(([id]) => id === r.id)))`);
    const back = await after('goTo(2020)'), reset = await after(`$('jump').click()`), last = await after('goTo(2021)');
    const searched = await after(`$('q').value = 'sotarks'; $('q').dispatchEvent(new Event('input'))`);
    const cleared = await after(`$('q').value = ''; $('q').dispatchEvent(new Event('input'))`);
    return [[first.place === 0 && next.place === 0, 'a year opens on somebody else than its first place'],
        [other.id === back.id, 'the person chosen is lost in another year'],
        [reset.place === 0 && last.place === 0, '“Back to 1st” still follows the person chosen before'],
        [searched.id === cleared.id, 'the person searched for is lost when the search is cleared'],
    ].filter(([fine]) => !fine).map(([, what]) => what);
}

// The main page names the first of every board, with their figure. The boards work both out again.
async function checkMainPage({ send, run }) {
    const { all_time: firsts } = await (await fetch(`${SITE}/data/home`)).json(), wrong = [];
    for (const { board, v } of firsts) {
        await send('Page.navigate', { url: `${SITE}/leaderboard?board=${board}` });
        await sleep(2500);
        const there = await run('settled("mappers") && settled("nominators") && BOARDS[board].files.every(f => got[f]) && rowsOf(board)[0].v');
        if (there !== v) wrong.push(`the main page says ${v} for ${board}, the board says ${there}`);
    }
    return wrong;
}

// The picture of the main page changes on its own, but never while somebody types or has paused it.
async function checkPictures({ send, run }) {
    await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });
    await send('Page.navigate', { url: SITE });
    await sleep(3000);
    const after = async action => {
        await run(`{ ${action}; turn() }`);
        await sleep(4000);
        return run(`({ credit: $('credit').textContent, layers: $('poster').children.length + $('backdrop').children.length })`);
    };
    const first = await run(`$('credit').textContent`), next = await after('');
    const typing = await after(`$('who').focus()`), typed = await after(`$('who').value = 'a'; $('who').blur()`);
    const paused = await after(`$('who').value = ''; $('hold').click()`), playing = await after(`$('hold').click()`);
    // One cover a visit: none comes back before all the others were shown.
    const visits = new Set(), covers = await run(`localStorage.removeItem('home-art'); queue.length`);
    for (let i = 0; i < covers; i++) {
        await run('window.before = true');
        await send('Page.navigate', { url: SITE });
        for (let wait = 0; wait < 100 && !await run(`!window.before && document.readyState !== 'loading' && queue.length > 0`); wait++) await sleep(50);
        visits.add(await run(`queue.at(-1)[0].art[0]`));
    }
    return [[next.credit !== first, 'the main picture does not change'],
        [next.layers === 2, 'the main picture before stays behind the new one'],
        [typing.credit === next.credit && typed.credit === next.credit, 'the main picture changes while somebody types'],
        [paused.credit === next.credit, 'the main picture changes while it is paused'],
        [playing.credit !== next.credit, 'the main picture stays still after a pause'],
        [visits.size === covers, `${covers} visits showed only ${visits.size} different main pictures`],
    ].filter(([fine]) => !fine).map(([, what]) => what);
}

async function main() {
    if (PICTURES) fs.mkdirSync(PICTURES, { recursive: true });
    const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'layout-'));
    const chrome = spawn(CHROME, ['--headless=new', '--hide-scrollbars', '--disable-background-timer-throttling', '--disable-renderer-backgrounding',
        '--disable-backgrounding-occluded-windows', `--remote-debugging-port=${PORT}`, `--user-data-dir=${profile}`, 'about:blank'], { windowsHide: true, stdio: 'ignore' });
    try {
        for (let i = 0; ; i++) {
            try { await fetch(`http://127.0.0.1:${PORT}/json/version`); break; } catch (e) { if (i > 50) throw e; await sleep(200); }
        }
        const jobs = SIZES.flatMap(size => Object.keys(STATES).map(state => [size, state])), found = [], total = jobs.length;
        await Promise.all(Array.from({ length: TABS }, async () => {
            const tab = await openTab();
            for (let job; job = jobs.shift();) found.push(...await check(tab, ...job));
        }));
        found.push(...(await Promise.all([checkFollowing, checkMainPage, checkPictures].map(async check => check(await openTab())))).flat());
        console.log(found.sort().join('\n') || `Nothing wrong on ${total} screens.`);
        return found.length ? 1 : 0;
    } finally {
        const closed = new Promise(done => chrome.once('exit', done));
        chrome.kill();
        await closed;
        fs.rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
    }
}
main().then(code => process.exit(code), e => { console.error(e); process.exit(2); });
