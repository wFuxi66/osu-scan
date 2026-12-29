// The leaderboards. The page comes with the first rows of the board in its address; the files
// behind it hold everybody, column by column, and every filter is worked out here.

// `on` lists the filters a board answers to, `files` what it is drawn from.
const BOARDS = {
    mappers: {
        tab: 'Most played', unit: 'plays', on: ['scope', 'mode', 'loved', 'leaveOut'], files: ['mappers'],
        desc: 'Plays on every difficulty they had a hand in.',
        notes: ['A difficulty made by several mappers counts its full plays for each of them.',
            'Ranked, approved and loved maps count, also the ones taken down for copyright. Qualified ones wait until they rank.',
            'osu! shows no total like this one, so it is our own sum.',
            'Plays on busy maps are read again every day, on every other map within a week.'],
    },
    sets: {
        tab: 'Most ranked sets', unit: 'mapsets', on: ['scope', 'mode', 'loved', 'leaveOut'], files: ['mappers'], opens: 'own',
        desc: 'The counts osu! shows on each profile.',
        notes: ['The board opens on the sets a mapper hosted. Guest and Both also count the sets they only made a difficulty for.',
            'Host is the ranked count on a profile, plus loved if you keep it on. Guest is the guest participation count. osu! includes qualified sets in both, and loved ones in the guest count.',
            'A set counts under one mode: the one the mapper made the most difficulties in.',
            'The counts are updated every hour.'],
    },
    favs: {
        tab: 'Most favourited', unit: 'favourites', on: ['mode', 'loved'], files: ['mappers'], map: 'Most favourited map',
        desc: 'Favourites on the ranked and loved sets they hosted.',
        notes: ['People favourite a set, not a difficulty, so only the host gets them.',
            'osu! shows no total like this one, so it is our own sum.',
            'Favourites on busy sets are read again every day, on every other set within a week.'],
    },
    subs: {
        tab: 'Most subscribed', unit: 'subscribers', on: [], files: ['mappers'],
        desc: 'Who people follow to hear about the next map.',
        notes: ['The mapping subscribers shown on a profile. The 1,000 most followed are read again every two days, everyone else within a month.',
            'Only mappers with a ranked or loved set are listed.'],
    },
    bns: {
        tab: 'Top nominators', unit: 'nominations', on: ['mode'], files: ['nominators'], map: 'Latest nomination',
        desc: 'Who pushes the most mapsets through to ranked.',
        notes: ['The nominated count on a profile: ranked, approved and qualified sets whose nomination still stands.',
            'Accounts osu! hides have no profile, so theirs are counted from the set pages that name them and can run a little short.'],
    },
    duos: {
        tab: 'Nominator duos', unit: 'sets together', on: ['mode', 'group'], files: ['nominators', 'duos'], map: 'Latest nomination together',
        desc: 'The pairs who keep nominating the same mapsets.',
        notes: ['A set counts once for each pair of people who nominated it in the same mode.',
            '“All sets” also counts the ones a third person nominated with them. “Only two” leaves those out.',
            '“Trios” counts a set once for each three people who nominated it in the same mode.'],
    },
};
// Who a row of the duos is: [key, label, title, description], the last two only when they differ from the board's.
const GROUPS = [['all', 'All sets'], ['two', 'Only two', 'Nominator duos', 'The pairs who keep nominating the same mapsets, with nobody else.'],
    ['trios', 'Trios', 'Nominator trios', 'The threes who nominated the same mapsets.']];
const SCOPES = [['all', 'Both'], ['own', 'Host'], ['guest', 'Guest']];
// What a board adds up: [on whose sets, only with loved maps on, the published figure].
const SUMS = {
    mappers: [['own', false, 'ownPlays'], ['own', true, 'ownLovedPlays'], ['guest', false, 'guestPlays'], ['guest', true, 'guestLovedPlays']],
    sets: [['own', false, 'rankedSets'], ['own', true, 'lovedSets'], ['guest', false, 'guestSets']],
    favs: [['any', false, 'favs'], ['any', true, 'lovedFavs']],
};
// Every host left out costs one request.
const MAX_LEFT_OUT = 10;

const params = new URLSearchParams(location.search);
const param = (name, allowed, fallback) => allowed.includes(params.get(name)) ? params.get(name) : fallback;
// Links shared before the redesign left the board out when it was the nominators.
let board = param('board', Object.keys(BOARDS), ['mode', 'loved'].some(k => params.has(k)) ? 'bns' : 'mappers');
let mode = param('mode', MODES.map(([k]) => k), 'all');
// Null until one is picked: each board then opens on its own. A shared link that leaves hosts out is about guests.
let scope = param('scope', SCOPES.map(([k]) => k), params.has('exclude') ? 'all' : null);
const opensOn = b => BOARDS[b].opens || 'all';
// Picking what the open board opens on anyway is the same as picking nothing: the address says neither.
const scopeOf = b => answersTo('scope') && scope && (b === board || scope !== opensOn(board)) ? scope : opensOn(b);
let group = param('group', GROUPS.map(([k]) => k), 'all');
let withLoved = params.get('loved') !== '0';
// A filter the open board does not have is out of sight, so the figures next to it leave it alone too.
const answersTo = filter => BOARDS[board].on.includes(filter);
const modeNow = () => answersTo('mode') ? mode : 'all', lovedNow = () => withLoved || !answersTo('loved');
let query = '';

/* ---- files ---- */

const got = {}, asked = new Set(), failed = new Set();
const places = {};      // {file: {person's id: their place in its columns}}

function need(...names) {
    for (const name of names) {
        if (got[name] || asked.has(name)) continue;
        asked.add(name);
        getFile(PAGE.files[name]).then(content => {
            got[name] = content;
            if (content.id) places[name] = new Map(content.id.map((id, i) => [id, i]));
            if (name === 'nominators') keepTitles(content.art);
        }).catch(() => failed.add(name)).then(() => { asked.delete(name); landed(name); });
    }
}
const keepTitles = arts => { for (const art of arts) if (art) TITLES.set(art[0], art); };

function landed(name) {
    if (name === 'mappers') {
        dropStrangers();
        if ($('leave-out-dialog').open) listHosts();
    }
    version++;
    render(true);
}
const settled = name => got[name] || failed.has(name);

function load() {
    failed.clear();     // whatever was missing is asked for again
    need(...BOARDS[board].files);
    need('mappers', 'nominators');
    render();
}

/* ---- figures ---- */

// Hosts left out: [{ id, guests }], `guests` missing until their figures arrive.
let leftOut = [];
let notLeftOut = [];        // ids from the address whose figures could not be read
let waiting = false;        // for the hosts in the address

const canLeaveOut = () => BOARDS[board].on.includes('leaveOut') && scopeOf(board) !== 'own';

// Working out and sorting everybody is only worth redoing when a filter or the data changes.
let version = 0, worked = { key: '' };
function current() {
    const key = [modeNow(), scopeOf('mappers'), scopeOf('sets'), group, lovedNow(), canLeaveOut(), version].join();
    if (worked.key !== key) worked = { key, values: {}, rows: {} };
    return worked;
}
const valuesOf = b => current().values[b] ??= b === 'subs' ? got.mappers.subs : b === 'bns' ? nominations() : sums(b);
const rowsOf = b => current().rows[b] ??= rankAll(b === 'duos' ? duos() : people(b));

const modesOn = () => modeNow() === 'all' ? MODE_KEYS : [mode];

function add(total, byMode) {
    for (const m of modesOn()) for (let i = 0; i < total.length; i++) total[i] += byMode[m][i];
}

function sums(b) {
    const { id, figures, extra } = got.mappers;
    const total = new Array(id.length).fill(0), guest = new Array(id.length).fill(0);
    for (const [side, loved, name] of SUMS[b]) {
        if (loved && !lovedNow() || side !== 'any' && scopeOf(b) !== 'all' && side !== scopeOf(b)) continue;
        const into = side === 'guest' ? guest : total;
        add(into, figures[name]);
        // Sets a profile counts under no mode.
        if (modeNow() === 'all') for (const [i, n] of Object.entries(extra[name] || {})) into[i] += n;
    }
    if (canLeaveOut()) for (const host of leftOut) for (const [who, byMode] of Object.entries(host.guests || {})) {
        const i = places.mappers.get(Number(who));
        if (i !== undefined) for (const m of modesOn()) {
            const [plays, sets, lovedPlays] = byMode[m] || [0, 0, 0];
            guest[i] -= b === 'sets' ? sets : withLoved ? plays : plays - lovedPlays;
        }
    }
    // Floored: a host's figures can be an update newer than the board they come off.
    return total.map((n, i) => n + Math.max(0, guest[i]));
}

function nominations() {
    const total = new Array(got.nominators.id.length).fill(0);
    add(total, got.nominators.figures);
    return total;
}

function artOf(b, id) {
    if (b === 'bns') return got.nominators.art[places.nominators.get(id)];
    const i = places.mappers.get(id), cover = b === 'favs' && got.mappers.favCover?.[i] || got.mappers.cover[i];
    return cover ? [cover] : null;
}

function people(b) {
    const { id, name } = b === 'bns' ? got.nominators : got.mappers, rows = [];
    valuesOf(b).forEach((v, i) => { if (v > 0) rows.push({ id: id[i], name: name[i], v, art: artOf(b, id[i]) }); });
    return rows;
}

function duos() {
    const [first, second, modes, counts, ids, newest, alone = [], newestAlone = {}, trios = [[], [], [], [], [], []]] = got.duos, rows = [];
    const [people, playedIn, sets, art] = group === 'trios' ? [trios.slice(0, 3), ...trios.slice(3)]
        : [[first, second], modes, group === 'two' ? alone : counts, newest];
    // The two files can be one update apart, and then lack a name.
    const names = ids.map(id => got.nominators.name[places.nominators.get(id)] ?? `Unknown_${id}`);
    sets.forEach((v, i) => {
        const m = MODE_KEYS[playedIn[i]], [a, b, c] = people.map(column => column[i]);
        const cover = group === 'two' && newestAlone[i] || art?.[i];
        if (v && (mode === 'all' || m === mode)) rows.push({ id: ids[a], id2: ids[b], id3: ids[c], name1: names[a], name2: names[b], name3: names[c],
            name: [a, b, c].filter(at => at !== undefined).map(at => names[at]).join(' '), mode: m, v, art: cover ? [cover] : null });
    });
    return rows;
}

const fact = (b, v, place) => [BOARDS[b].unit, v > 99999 ? compact.format(v) : num(v), ordinal(place)];
const otherBoards = () => Object.keys(BOARDS).filter(b => b !== board && b !== 'duos');
// The first hundred rows bring the names of their maps. The others are in many small files, by the map's id.
const needTitle = r => {
    if (!r.art || r.art[1] || TITLES.has(r.art[0])) return;
    const file = PAGE.titles[r.art[0] % PAGE.titles.length];
    if (asked.has(file) || failed.has(file)) return;
    asked.add(file);
    // One that came is never asked for again: after an update it can lack a name this page still wants.
    getFile(file).then(keepTitles).catch(() => { failed.add(file); asked.delete(file); }).then(() => { if (Stage.rows.length) Stage.paint(); });
};
const factsOf = r => { needTitle(r); return facts(r); };
const facts = r => r.id2 ? [['mode', MODE_NAMES[r.mode]]] : otherBoards().flatMap(b => {
    const i = places[BOARDS[b].files[0]]?.get(r.id), v = i === undefined ? 0 : valuesOf(b)[i];
    return v > 0 ? [fact(b, v, placeAmong(valuesOf(b), v))] : [];
});

/* ---- the rows that came with the page ---- */

const firstRows = Object.fromEntries(Object.entries(PAGE.top).map(([b, { total, rows }]) => [b, { total,
    rows: rankAll(rows.map(r => ({ ...r, name: r.name ?? `${r.name1} ${r.name2}`, v: r.v ?? r.on[b][0] }))) }]));
for (const { rows } of Object.values(firstRows)) keepTitles(rows.map(r => r.art));
const factsThere = r => r.id2 ? facts(r) : otherBoards().filter(b => r.on[b]).map(b => fact(b, ...r.on[b]));
const filtered = () => mode !== 'all' || group !== 'all' || scope !== null || !withLoved || leftOut.length || query;

/* ---- page ---- */

function syncURL() {
    const p = new URLSearchParams({ board }), on = BOARDS[board].on;
    // The ones that failed stay in the address, so that reloading tries them again.
    const hosts = on.includes('leaveOut') ? [...leftOut.map(h => h.id), ...notLeftOut] : [];
    // With hosts left out, an address that names no scope is read as `all`.
    if (on.includes('scope') && scopeOf(board) !== (hosts.length ? 'all' : opensOn(board))) p.set('scope', scopeOf(board));
    if (mode !== 'all' && on.includes('mode')) p.set('mode', mode);
    if (!withLoved && on.includes('loved')) p.set('loved', '0');
    if (group !== 'all' && on.includes('group')) p.set('group', group);
    if (hosts.length) p.set('exclude', hosts.join(','));
    history.replaceState(null, '', `${location.pathname}?${p}`);
}

// `stay`: more data came in, the visitor did nothing, so nothing may move.
function render(stay = false) {
    const cfg = BOARDS[board], [, , title, desc] = cfg.on.includes('group') ? GROUPS.find(([k]) => k === group) : [];
    $('title').textContent = title || cfg.tab;
    $('desc').textContent = desc || cfg.desc;
    redraw('tabs', choices(Object.entries(BOARDS).map(([k, b]) => [k, b.tab]), board));
    for (const f of ['scope', 'mode', 'loved', 'group']) $(f).hidden = !cfg.on.includes(f);
    redraw('mode', choices(MODES, mode, modeIcon));
    redraw('scope', choices(SCOPES, scopeOf(board)));
    redraw('group', choices(GROUPS, group));
    redraw('loved', choices([['1', 'Loved maps']], withLoved ? '1' : '0'));
    renderLeaveOut();
    syncURL();

    const here = cfg.files.every(name => got[name]), lost = cfg.files.some(name => failed.has(name));
    if (firstRows[board] && !filtered() && !(here && settled('mappers') && settled('nominators'))) {
        if (lost) notice(`Only the first ${num(firstRows[board].rows.length)} could be loaded.${button('retry', 'Try again')}`);
        return Stage.show(firstRows[board].rows, { unit: cfg.unit, map: cfg.map, total: firstRows[board].total, facts: factsThere, stay });
    }
    if (lost) return Stage.message('This board could not be loaded.', button('retry', 'Try again'));
    if (!here || waiting) return Stage.message('Loading the board…');
    const all = rowsOf(board);
    Stage.show(matching(all, query), {
        unit: cfg.unit, map: cfg.map, total: all.length, facts: factsOf, stay,
        empty: query ? nobody(query, modeNow()) : ['Nobody on this board.'],
    });
}

onPick('tabs', k => { board = k; load(); });
onPick('mode', k => { mode = k; load(); });
onPick('scope', k => { scope = k; load(); });
onPick('group', k => { group = k; load(); });
onPick('loved', () => { withLoved = !withLoved; load(); });
$('q').oninput = e => { query = e.target.value.trim().toLowerCase(); render(); };
$('open-notes').onclick = () => {
    const sets = got[BOARDS[board].files[0]]?.sets;
    $('notes-title').textContent = `How “${BOARDS[board].tab}” counts`;
    $('notes-body').innerHTML = BOARDS[board].notes.map(n => `<p>${n}</p>`).join('')
        + (PAGE.updated ? `<p>Last update: ${day(PAGE.updated, { year: 'numeric', hour: '2-digit', minute: '2-digit' })} UTC${sets ? `, ${num(sets)} mapsets` : ''}.</p>` : '');
    $('notes').showModal();
};

/* ---- leaving hosts out ---- */

const nameOf = id => { const name = got.mappers?.name[places.mappers.get(id)]; return name ? plainName(id, name) : 'A host'; };

let byName = null;          // {name in lower case: id} of every host, most played first
function hosts() {
    if (byName || !got.mappers) return byName;
    const { id, name, figures } = got.mappers;
    const sum = (i, ...names) => names.reduce((n, f) => n + MODE_KEYS.reduce((a, m) => a + figures[f][m][i], 0), 0);
    byName = new Map();
    const played = id.map((who, i) => [name[i], who, sum(i, 'rankedSets', 'lovedSets'), sum(i, 'ownPlays', 'ownLovedPlays')])
        .filter(([called, who, sets]) => sets && !isGone(who, called) && !isUnread(who, called))
        .sort((a, b) => b[3] - a[3]);
    // Two can share a name, when one of them is restricted or was renamed: the most played has it.
    for (const [called, who] of played) if (!byName.has(called.toLowerCase())) byName.set(called.toLowerCase(), who);
    return byName;
}
function listHosts() {
    if (!$('hosts').children.length && hosts()) $('hosts').innerHTML = [...byName.values()].map(id => `<option value="${nameOf(id)}">`).join('');
}

function renderLeaveOut() {
    $('leave-out').hidden = !canLeaveOut();
    $('open-leave-out').innerHTML = !leftOut.length ? 'Leave out a host'
        : `Leaving out ${leftOut.length === 1 ? nameOf(leftOut[0].id) : `${leftOut.length} hosts`}`;
    redraw('chips', leftOut.map(h => `<button type="button" data-k="${h.id}" aria-busy="${!h.guests}" aria-label="Count ${nameOf(h.id)}’s sets again">${nameOf(h.id)} ×</button>`).join(''));
    $('host').disabled = leftOut.length >= MAX_LEFT_OUT;
    notice(!notLeftOut.length || !canLeaveOut() ? '' : `${notLeftOut.length === 1 ? nameOf(notLeftOut[0]) : `${notLeftOut.length} hosts`} could not be left out just now, so this board still counts the guest difficulties on their sets.`
        + button('leave-out-again', 'Try again'));
}
function notice(html) {
    $('notice').hidden = !html;
    if (html && drawn.notice !== html) $('notice').innerHTML = drawn.notice = html;
}

// An address can name somebody who is not on the board (any more).
function dropStrangers() {
    if (got.mappers) leftOut = leftOut.filter(h => places.mappers.has(h.id));
}

const readGuests = id => getJSON(`/api/host_guests/${id}`).then(d => d.guests);

// The hosts in a shared address. Until they are out, the board would show the wrong figures.
async function leaveOutLinked(ids) {
    waiting = true;
    notLeftOut = [];
    leftOut = ids.map(id => ({ id }));
    await Promise.all(leftOut.map(h => readGuests(h.id).then(guests => h.guests = guests, () => notLeftOut.push(h.id))));
    leftOut = leftOut.filter(h => !notLeftOut.includes(h.id));      // one added meanwhile is still being read
    dropStrangers();
    waiting = false;
    version++;
    render();
}
ACTS['leave-out-again'] = () => { leaveOutLinked([...leftOut.map(h => h.id), ...notLeftOut]); render(); };

async function leaveOut(id) {
    if (leftOut.some(h => h.id === id) || leftOut.length >= MAX_LEFT_OUT) return;
    const host = { id };
    leftOut.push(host);
    renderLeaveOut();
    try {
        host.guests = await readGuests(id);
    } catch {
        // Left in place it would read as applied while taking nothing out.
        leftOut = leftOut.filter(h => h !== host);
        $('leave-out-msg').innerHTML = `Could not read ${nameOf(id)}’s sets just now. Try again in a moment.`;
    }
    notLeftOut = notLeftOut.filter(other => other !== id);
    version++;
    render();
}

$('open-leave-out').onclick = () => {
    $('leave-out-msg').textContent = '';
    $('leave-out-dialog').showModal();
    setTimeout(listHosts);      // thousands of names, after the dialog is on screen
};
$('leave-out-form').onsubmit = e => {
    e.preventDefault();
    const typed = $('host').value.trim(), id = hosts()?.get(typed.toLowerCase());
    $('leave-out-msg').textContent = !typed || id ? '' : byName ? `Nobody called “${typed}” hosts a set on this board.` : 'The list of hosts is still loading. Try again in a moment.';
    if (id) { $('host').value = ''; leaveOut(id); }
};
onPick('chips', k => {
    leftOut = leftOut.filter(h => h.id !== Number(k));
    version++;
    render();
    if (document.activeElement === document.body) ($('chips').querySelector('button') || $('leave-out-dialog').querySelector('[data-close]')).focus();
});

const linked = [...new Set((params.get('exclude') || '').split(',').filter(s => /^\d+$/.test(s)).map(Number))].slice(0, MAX_LEFT_OUT);
if (linked.length) leaveOutLinked(linked);
load();
