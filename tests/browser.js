// Runs the scripts of the leaderboards against a page that only pretends. test_browser.py starts it, and
// sends what the site answers and what every filter has to show. Nothing is drawn: layout.js looks at that.
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const test = require('node:test');
const vm = require('vm');

const { pages, yearsPage, answers, hosts, cases } = JSON.parse(fs.readFileSync(0, 'utf8'));
const SCRIPTS = ['people', 'stage', 'boards', 'years'].map(name => path.join(__dirname, '..', 'static', `${name}.js`));

function element() {
    const heard = {};
    return { style: { setProperty() { } }, dataset: {}, classList: { add() { }, contains: () => false }, children: [], innerHTML: '', textContent: '', value: '',
        addEventListener: (type, use) => (heard[type] ??= []).push(use), fire: (type, event) => heard[type].forEach(use => use(event)),
        querySelector: what => what === '.value' ? element() : null, querySelectorAll: () => [], contains: () => false, getBoundingClientRect: () => ({ top: 0 }),
        getContext: () => ({ drawImage() { } }), append() { }, replaceChildren() { }, insertBefore() { }, setAttribute() { }, focus() { } };
}

// `lost` and `slow` match the addresses that fail and the ones that wait for `arrive`. Both can change on the way.
// `body` makes what the copy of the files sends. With `years`, what the server writes into that page, it is that page.
async function open(search = '', { lost = /^$/, slow = /^$/, mirror = '', body, years } = {}) {
    const elements = {}, $ = id => elements[id] ??= element(), waiting = [];
    const page = { ...element(), $, lost, slow, asked: [], address: search };
    $('page').textContent = JSON.stringify(years || pages[new URLSearchParams(search).get('board') || 'mappers']);
    const window = vm.createContext({ URLSearchParams, AbortController, Response, TransformStream, setTimeout, clearTimeout, Image: class { }, navigator: {}, innerWidth: 400, innerHeight: 800, scrollY: 0,
        location: { search, pathname: '/leaderboard' }, history: { replaceState: (state, title, to) => page.address = to.replace('/leaderboard', '') },
        matchMedia: () => ({ matches: true }), requestAnimationFrame() { }, addEventListener: page.addEventListener, scrollTo() { },
        document: { ...element(), getElementById: $, querySelector: element, querySelectorAll: what => what === 'dialog' ? [$('leave-out-dialog')] : [], createElement: element, documentElement: { dataset: { mirror } }, fonts: { ready: Promise.resolve() } },
        fetch: async (address, { signal } = {}) => {
            page.asked.push(address);
            if (page.slow.test(address)) await new Promise(done => waiting.push([address, done]));
            if (page.lost.test(address)) throw new TypeError('Failed to fetch');
            if (mirror && address.startsWith(mirror)) return new Response(body(JSON.stringify(answers[address.slice(mirror.length)]), signal));
            return { ok: address in answers, status: 404, json: async () => structuredClone(answers[address]) };
        } });
    window.window = window;
    page.run = code => vm.runInContext(code, window);
    page.settle = () => new Promise(done => setImmediate(done));
    page.click = (row, k) => { $(row).fire('click', { target: { closest: () => ({ dataset: { k: String(k) } }) } }); return page.settle(); };
    page.arrive = (which = /./) => { for (const [address, done] of waiting) if (which.test(address)) done(); return page.settle(); };
    page.rows = () => Array.from(page.run('Stage.rows'), r => [[r.id, r.id2, r.id3, r.mode].filter(Boolean).join(), r.v]);
    for (const file of SCRIPTS.filter(file => !file.endsWith(years ? 'boards.js' : 'years.js'))) vm.runInContext(fs.readFileSync(file, 'utf8'), window, { filename: file });
    await page.settle();
    return page;
}
const sorted = rows => [...rows].sort(([a], [b]) => a < b ? -1 : 1);

test('every filter shows the figures of the maps it leaves', async () => {
    const plain = await open(), without = await open(`?exclude=${hosts}`);
    for (const [board, mode, scope, loved, leaveOut, figures] of cases) {
        const page = leaveOut ? without : plain;
        await Promise.all([page.click('tabs', board), page.click('mode', mode), scope && page.click(board === 'duos' ? 'group' : 'scope', scope),
            page.run('withLoved') !== loved && page.click('loved', '1')]);
        assert.deepStrictEqual(sorted(page.rows()), sorted(Object.entries(figures)), [board, mode, scope, loved, leaveOut].join());
    }
});

test('the first rows are the ones the files give', async () => {
    for (const board of Object.keys(pages)) {
        const before = await open(`?board=${board}`, { slow: /^\/data/ }), first = before.rows();
        await before.arrive();
        assert.ok(first.length);
        assert.deepStrictEqual(before.rows().slice(0, first.length), first, board);
    }
});

test('our own server answers when the copy of the files does not', async () => {
    const page = await open('?board=sets&scope=guest', { mirror: 'https://copy.test', lost: /^https/ });
    assert.ok(page.asked.some(address => address.startsWith('https://copy.test/data/')));
    assert.ok(page.rows().length);
});

test('a copy that stops halfway is given up, one that is only slow is not', async t => {
    t.mock.timers.enable({ apis: ['setTimeout'] });
    const read = async pieces => {      // one piece every ten seconds
        const page = await open('?board=sets&scope=guest', { mirror: 'https://copy.test', body: (text, signal) => new ReadableStream({ start(out) {
            const bytes = new TextEncoder().encode(text), size = Math.ceil(bytes.length / 6);
            signal.addEventListener('abort', () => out.error(signal.reason));
            for (let i = 0; i < pieces; i++) setTimeout(() => { out.enqueue(bytes.slice(i * size, (i + 1) * size)); if (i === 5) out.close(); }, i * 10000);
        } }) });
        for (let s = 0; s < 70; s += 5) { t.mock.timers.tick(5000); await page.settle(); }
        assert.ok(page.rows().length);
        return page.asked.some(address => address.startsWith('/data/'));
    };
    assert.ok(await read(3));
    assert.ok(!await read(6));
});

test('a board opens on its first place, also when its file came in late', async () => {
    const page = await open('?board=subs', { slow: /mappers/ }), at = () => page.run('Stage.rows.indexOf(Stage.picked)');
    await page.click('tabs', 'mappers');
    await page.arrive();
    assert.strictEqual(at(), 0);
    // Whoever is chosen stays on screen when the rest comes in.
    const chosen = await open('?board=subs', { slow: /mappers/ });
    const id = chosen.run('Stage.pick(3); Stage.picked.id');
    await chosen.arrive();
    assert.strictEqual(chosen.run('Stage.picked.id'), id);
});

test('an address opens the board it was copied from', async () => {
    const page = await open();
    page.run(`leaveOut(${hosts[0]})`);
    for (const scope of [null, 'all', 'own', 'guest']) for (const board of ['mappers', 'sets']) {
        await page.click('tabs', board);
        if (scope) await page.click('scope', scope);
        const again = await open(page.address);
        assert.deepStrictEqual(again.rows(), page.rows(), page.address);
        assert.strictEqual(again.$('info').innerHTML, page.$('info').innerHTML, page.address);
    }
});

test('a list cut short says so, and can be asked for again', async () => {
    const page = await open('', { lost: /mappers/ }), notice = page.$('notice');
    assert.ok(page.rows().length && !notice.hidden && notice.innerHTML.includes('data-act="retry"'));
    page.lost = /^$/;
    page.run('ACTS.retry()');
    await page.settle();
    assert.ok(notice.hidden && page.run('got.mappers'));
});

test('a filter that is out of sight changes nothing', async () => {
    for (const board of ['subs', 'bns', 'favs']) {
        const page = await open('?loved=0&scope=guest&board=mappers' + (board === 'subs' ? '&mode=taiko' : ''));
        await page.click('tabs', board);
        if (board === 'favs') await page.click('loved', '1');       // that board has this one
        const again = await open(page.address);
        assert.strictEqual(page.$('info').innerHTML, again.$('info').innerHTML, board);
    }
});

test('a host added while a shared link is still being read is left out too', async () => {
    const page = await open(`?exclude=${hosts[0]}`, { slow: /guests/ });
    page.run(`leaveOut(${hosts[1]})`);
    await page.arrive(new RegExp(`/${hosts[0]}$`));
    await page.arrive();
    assert.strictEqual(page.address, `?board=mappers&exclude=${hosts[0]}%2C${hosts[1]}`);
    assert.deepStrictEqual(page.rows(), (await open(page.address)).rows());
});

test('the names of maps are asked for again after a failure', async () => {
    const page = await open('?board=duos&group=trios', { lost: /titles/ }), asked = () => page.asked.filter(address => address.includes('titles')).length;
    page.run('TITLES.clear(); Stage.paint()');      // in this small world the nominators bring almost every name
    await page.settle();
    assert.strictEqual(asked(), 1);
    page.lost = /^$/;
    await page.click('group', 'two');
    assert.strictEqual(asked(), 2);
    assert.match(page.$('info').innerHTML, /Latest nomination together/);
});

test('a file that no longer has the name of a map is asked for once', async () => {
    const page = await open('?board=duos&group=trios'), { titles } = pages.mappers, before = titles.map(file => answers[file]);
    page.slow = /titles/;
    for (const file of titles) answers[file] = [];
    page.run('TITLES.clear(); asked.clear(); Stage.paint()');
    const asked = page.asked.length;
    await page.arrive();
    assert.strictEqual(page.asked.length, asked);
    titles.forEach((file, i) => answers[file] = before[i]);
});

test('of two hosts with one name, the most played is the one left out', async () => {
    const page = await open(), [first, second] = page.run('hosts()').values();
    page.run(`byName = null; got.mappers.name[places.mappers.get(${second})] = got.mappers.name[places.mappers.get(${first})]`);
    assert.strictEqual(page.run('hosts()').values().next().value, first);
});

test('a dialog closes on a click around it, not on its own edge', async () => {
    const page = await open(), dialog = page.$('leave-out-dialog');
    let closed = 0;
    Object.assign(dialog, { close: () => closed++, closest: () => null, getBoundingClientRect: () => ({ left: 50, top: 50, right: 350, bottom: 350 }) });
    const click = x => { dialog.fire('pointerdown', { clientX: x, clientY: 200 }); dialog.fire('click', { target: dialog }); return closed; };
    assert.deepStrictEqual([click(60), click(20)], [0, 1]);
});

test('in January, a year that has a file and cannot be read is not called empty', async () => {
    const { files } = yearsPage, last = Math.max(...Object.keys(files));
    const says = async address => (await open(`?year=${last}`, { lost: /year/, years: { files: { ...files, [last]: address }, featured: last - 1 } })).$('said').innerHTML;
    assert.strictEqual(await says(`/data/year/${last}.0123.json`), 'This board could not be loaded.');
    assert.strictEqual(await says(`/data/year/${last}`), `Nobody yet in ${last}.`);
});

test('a year that is over does not wait for anybody', async () => {
    const page = await open('?year=2010', { years: yearsPage });
    page.run('loaded[2010].noms = []');
    await page.click('tabs', 'noms');
    assert.strictEqual(page.$('said').innerHTML, 'Nobody on this board.');
});

test('plays and favourites of a year, from the first one that has them', async () => {
    const page = await open('?year=2026&board=plays', { years: yearsPage });
    for (const board of ['plays', 'favs']) {
        await page.click('tabs', board);
        const figures = page.run(`loaded[2026].${board}.map(([, , byMode]) => byMode.reduce((a, b) => a + b))`).filter(Boolean);
        assert.ok(figures.length > 1);
        assert.deepStrictEqual([...page.run('Stage.rows.map(r => r.v)')], [...figures].sort((a, b) => b - a));
        assert.match(page.$('desc').textContent, /early January/);
    }
    await page.click('years', '2010');
    assert.strictEqual(page.run('board'), 'ranked');
    assert.doesNotMatch(page.$('tabs').innerHTML, /Plays|Favourites/);
    assert.strictEqual((await open('?year=2010&board=plays', { years: yearsPage })).run('board'), 'ranked');
});

test('whoever is chosen stays in view when a tablet is turned', async () => {
    const page = await open(), list = page.$('carousel');
    page.run('Stage.pick(30)');
    Object.assign(list, { scrollTop: 0, clientHeight: 700, offsetTop: 0 });
    page.run('narrow.matches = false');
    page.fire('resize');
    assert.strictEqual(list.scrollTop, 30 * 77 - (700 - 77) / 2);
});

test('the pictures of the home page stop once less motion is asked for', async () => {
    const page = await open();
    page.run(fs.readFileSync(path.join(__dirname, '..', 'static', 'home.js'), 'utf8'));
    page.run('narrow.matches = false; matchMedia = () => ({ matches: false })');
    assert.ok(!page.run('busy()'));
    page.run('matchMedia = () => ({ matches: true })');
    assert.ok(page.run('busy()'));
});
