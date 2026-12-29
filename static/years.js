// The year rankings. A year's file holds [id, name, [figure per mode], art] for each board.
const BOARDS = { ranked: ['Mapsets ranked', 'mapsets'], gds: ['Guest difficulties', 'guest sets'], noms: ['Nominations', 'nominations'],
    plays: ['Most played', 'plays to date'] };
const params = new URLSearchParams(location.search);
const linkedYear = Number(params.get('year'));
let year = PAGE.files[linkedYear] ? linkedYear : PAGE.featured;
let board = Object.hasOwn(BOARDS, params.get('board')) ? params.get('board') : 'ranked';
let mode = Object.hasOwn(MODE_NAMES, params.get('mode')) ? params.get('mode') : 'all';
let query = '';
const loaded = {};              // year -> its data, 'loading' or 'failed'

const inMode = byMode => mode === 'all' ? byMode.reduce((a, b) => a + b, 0) : byMode[MODE_KEYS.indexOf(mode)];
// A file from before the plays has none until the next update.
const rowsOf = (data, b) => (data[b] || []).map(([id, name, byMode, art]) => ({ id, name, art, v: inMode(byMode) })).filter(r => r.v);

const summary = d => `${num(d.sets)} mapsets ranked by ${num(d.ranked.length)} mappers`
    + (isOver(year) || !PAGE.updated ? '.' : ` so far, as of ${day(PAGE.updated)}.`);

function render() {
    const d = loaded[year], [, unit] = BOARDS[board];
    $('title').textContent = `${year} in mapping`;
    $('desc').textContent = d?.sets ? summary(d) : '';
    redraw('tabs', choices(Object.entries(BOARDS).map(([k, [tab]]) => [k, tab]), board));
    redraw('mode', choices(MODES, mode, modeIcon));
    const p = new URLSearchParams({ year, board });
    if (mode !== 'all') p.set('mode', mode);
    history.replaceState(null, '', `${location.pathname}?${p}`);

    if (d === 'loading' || !d) return Stage.message('Loading the year…');
    // Through January the new year can still be without its first update, and its file without a version.
    if (d === 'failed') return Stage.message(year > PAGE.featured && !PAGE.files[year].endsWith('.json') ? `Nobody yet in ${year}.` : 'This board could not be loaded.', button('retry', 'Try again'));
    const rows = rankAll(rowsOf(d, board));
    const others = Object.keys(BOARDS).filter(b => b !== board).map(b => [BOARDS[b][1], rowsOf(d, b)]);
    Stage.show(matching(rows, query), {
        unit, total: rows.length, where: ` in ${year}`, map: board === 'plays' ? 'Their most played map' : undefined,
        facts: r => others.flatMap(([label, there]) => {
            const row = there.find(x => x.id === r.id);
            return row ? [[label, row.v > 99999 ? compact.format(row.v) : num(row.v), ordinal(placeAmong(there.map(x => x.v), row.v))]] : [];
        }),
        empty: query ? nobody(query, mode) : [isOver(year) ? 'Nobody on this board.' : `Nobody yet in ${year}.`],
    });
}

function load() {
    const y = year;
    if (!loaded[y] || loaded[y] === 'failed') {
        loaded[y] = 'loading';
        getFile(PAGE.files[y]).then(d => loaded[y] = d, () => loaded[y] = 'failed').then(() => { if (y === year) render(); });
    }
    render();
}

$('years').innerHTML = Object.keys(PAGE.files).sort((a, b) => b - a).map(y => `<button type="button" data-k="${y}"><span>${y}</span></button>`).join('');
function goTo(y) {
    year = y;
    for (const b of $('years').children) {
        b.setAttribute('aria-pressed', String(Number(b.dataset.k) === y));
        if (Number(b.dataset.k) === y) $('years').scrollLeft = b.offsetLeft - ($('years').clientWidth - b.offsetWidth) / 2;
    }
    load();
}
onPick('years', k => goTo(Number(k)));
onPick('tabs', k => { board = k; render(); });
onPick('mode', k => { mode = k; render(); });
$('q').oninput = e => { query = e.target.value.trim().toLowerCase(); render(); };
$('open-notes').onclick = () => $('notes').showModal();
goTo(year);
