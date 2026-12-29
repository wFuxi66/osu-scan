// Song select, on the boards, the years and the results: whoever is picked fills the left of
// the screen, the list runs down the right.
const phone = () => narrow.matches;
const rowHeight = () => phone() ? 71 : 77;      // a panel and its gap, as in templates/style.css
const glide = () => matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth';

const MODES = [['all', 'All'], ['osu', 'osu!'], ['taiko', 'Taiko'], ['catch', 'Catch'], ['mania', 'Mania']];
const MODE_KEYS = MODES.slice(1).map(([k]) => k);      // the order of every published split by mode
const MODE_NAMES = Object.fromEntries(MODES);
// The modes as osu! draws them, in the colour of the text around them.
const MODE_SHAPES = {
    osu: '<circle cx="12" cy="12" r="5.6"/>',
    taiko: '<path d="M10.9 6.2a5.9 5.9 0 0 0 0 11.6zM13.1 6.2a5.9 5.9 0 0 1 0 11.6z"/>',
    catch: '<circle cx="9.6" cy="7.8" r="2"/><circle cx="15.4" cy="12" r="2"/><circle cx="9.6" cy="16.2" r="2"/>',
    mania: '<rect x="10.9" y="5.6" width="2.2" height="12.8" rx="1.1"/><rect x="7" y="8" width="2.2" height="8" rx="1.1"/><rect x="14.8" y="8" width="2.2" height="8" rx="1.1"/>',
};
const modeIcon = k => MODE_SHAPES[k] ? '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="10" fill="none" stroke="currentColor" stroke-width="2.2"/>'
    + `<g fill="currentColor">${MODE_SHAPES[k]}</g></svg>` : '';

// One row of choices: [[key, label], ...]. With `icon` the label can be hidden, so it gets a tooltip.
const choices = (items, picked, icon) => items.map(([k, label]) =>
    `<button type="button" data-k="${k}" aria-pressed="${k === picked}"${icon ? ` title="${label}"` : ''}>${icon ? icon(k) : ''}<span>${label}</span></button>`).join('');
// Redrawing a row of buttons must not take the keyboard's place on it away.
const drawn = {};
function redraw(id, html) {
    if (drawn[id] === html) return;
    drawn[id] = html;
    const held = $(id).contains(document.activeElement) ? document.activeElement.dataset.k : null;
    $(id).innerHTML = html;
    if (held !== null) $(id).querySelector(`[data-k="${held}"]`)?.focus({ preventScroll: true });
    // A phone scrolls the boards sideways, and the one that is open has to be in view.
    const on = id === 'tabs' && $(id).querySelector('[aria-pressed=true]');
    if (on) $(id).scrollLeft = on.offsetLeft - ($(id).clientWidth - on.offsetWidth) / 2;
}
const onPick = (id, use) => $(id).addEventListener('click', e => {
    const b = e.target.closest('button');
    if (b) use(b.dataset.k);
});

// Highest first, names settling a tie, as boards.py orders them. Equal figures share a rank.
function rankAll(rows) {
    for (const r of rows) r.low = r.name.toLowerCase();
    rows.sort((a, b) => b.v - a.v || (a.low < b.low ? -1 : a.low > b.low ? 1 : 0));
    rows.forEach((r, i) => r.rank = i && r.v === rows[i - 1].v ? rows[i - 1].rank : i + 1);
    return rows;
}
const placeAmong = (values, v) => values.reduce((place, other) => place + (other > v), 1);
const matching = (rows, query) => query ? rows.filter(r => r.low.includes(query)) : rows;
const nobody = (query, mode = 'all') => [`Nobody ${mode === 'all' ? 'here' : `in ${MODE_NAMES[mode]}`} matches <b>${esc(query)}</b>.`,
    mode === 'all' ? '' : button('all-modes', 'Search all modes')];

// Buttons inside text that is drawn again and again.
const button = (act, label) => ` <button class="btn main" type="button" data-act="${act}">${label}</button>`;
const ACTS = {
    'all-modes': () => $('mode').querySelector('[data-k=all]').click(),
    'to-row': () => Stage.reach(Stage.rows.indexOf(Stage.picked), true),
    'retry': () => load(),      // each page has its own
};
document.addEventListener('click', e => ACTS[e.target.closest('[data-act]')?.dataset.act]?.());

const warmed = new Set();
function warm(r) {
    if (!r?.art || warmed.has(r.art[0]) || navigator.connection?.saveData) return;
    warmed.add(r.art[0]);
    const img = new Image();
    img.fetchPriority = 'low';
    img.src = cover(r, 'fullsize');
}

const TITLES = new Map();       // {set id: [set id, title, artist]} for rows that only know the id
function mapLine(r, label = 'Most played map') {
    const [id, title, artist] = r.art && (r.art[1] ? r.art : TITLES.get(r.art[0])) || [];
    return title ? `<p class="mapline">${label}: <a href="https://osu.ppy.sh/beatmapsets/${id}" target="_blank" rel="noopener">${esc(artist)} - ${esc(title)}</a></p>` : '';
}

const searching = () => $('q').value.trim();

const Stage = {
    rows: [], picked: null, opt: {}, info: '',
    followed: null,     // whoever the visitor chose or searched for; without one, every board opens on its first place

    // opt: { unit, total, map (what the picture is), where, facts(row) -> [[label, value, note]], empty: [text, button], stay }
    show(rows, opt) {
        const same = (a, b) => a.id === b.id && a.id2 === b.id2 && a.id3 === b.id3 && a.mode === b.mode;
        const alike = (a, b) => b && same(a, b) && a.v === b.v && a.rank === b.rank && a.art?.[0] === b.art?.[0];
        const wanted = opt.stay && this.rows.length ? this.picked : this.followed;       // a message shows nobody to stay on
        const before = this.rows, known = wanted && rows.find(r => same(r, wanted));
        this.rows = rows; this.opt = opt;
        this.picked = known || rows[0] || null;
        if (searching() && this.picked) this.followed = this.picked;
        if (!rows.length) return this.message(...opt.empty);
        $('said').textContent = '';
        if (opt.stay && known && before.length) {
            // The same board with more behind it: whatever is on screen stays where it is.
            for (const p of document.querySelectorAll('.panel')) if (!alike(before[p.dataset.i], rows[p.dataset.i])) p.remove();
            document.querySelector('.track').style.height = `${rows.length * rowHeight()}px`;
            this.draw();
            return this.paint();
        }
        $('carousel').innerHTML = '<div class="track"></div>';
        this.paint();
        this.layout();
    },
    message(html, action = '') {
        this.rows = [];
        $('carousel').innerHTML = `<div class="none">${html}${action}</div>`;
        $('said').innerHTML = html;
        $('info').innerHTML = this.info = '';
        paintScene(null);
        this.jumpButton(0);
    },
    layout() {
        const track = document.querySelector('.track');
        if (!track) return;
        track.style.height = `${this.rows.length * rowHeight()}px`;
        track.innerHTML = '';
        this.draw();
        // Whoever is picked is on screen, wherever they stand on this board.
        if (!phone()) this.reach(this.rows.indexOf(this.picked));
    },
    // How far the list has moved past the top of what is showing it.
    offset() {
        const top = document.querySelector('.track').getBoundingClientRect().top;
        return phone() ? -top : $('carousel').getBoundingClientRect().top - top;
    },
    // Only the rows in view exist: the longest board has 18,000 of them.
    draw() {
        const track = document.querySelector('.track');
        if (!track) return;
        const row = rowHeight(), offset = this.offset(), height = phone() ? innerHeight : $('carousel').clientHeight;
        // A finger is faster than the pictures, so a phone gets its rows well ahead.
        const spare = phone() ? 8 : 4, from = Math.floor(offset / row), to = Math.ceil((offset + height) / row);
        const first = Math.max(0, from - spare), last = Math.min(this.rows.length - 1, to + spare);
        this.jumpButton(offset);
        // Read before anything is written, or every row would lay the page out again.
        const curve = phone() ? null : this.curve(height);
        const there = new Map();
        for (const p of [...track.children]) {
            const i = Number(p.dataset.i);
            if ((i < first || i > last) && p !== document.activeElement) p.remove(); else there.set(i, p);
        }
        let missing = [];
        for (let i = first; i <= last; i++) if (!there.has(i)) missing.push(i);
        // All that is on screen at once; the rows ahead two per frame, nearest first, or the scrolling stutters.
        if (curve === null && there.size) {
            const away = i => i < from ? from - i : Math.max(0, i - to);
            const ahead = missing.filter(away).sort((a, b) => away(a) - away(b));
            missing = [...missing.filter(i => !away(i)), ...ahead.slice(0, 2)].sort((a, b) => a - b);
            if (ahead.length > 2) drawSoon();
        }
        for (const i of missing) {
            const p = this.panel(i);
            track.insertBefore(p, [...track.children].find(c => c.dataset.i > i) || null);
            there.set(i, p);
        }
        if (curve) for (const [i, p] of there) this.bend(p, curve, i * row - offset, height);
    },
    // Puts a row whose top is at `y` on the curve. Its figure moves back as much: those stay in one column.
    // Given a timeline the browser moves both by itself as the list scrolls. Doing it here on every scroll made slow computers stutter.
    bend(p, curve, y, height) {
        const parts = [[p, x => `translateX(${x.toFixed(1)}px) skewX(-10deg)`], [p.querySelector('.value'), x => `translateX(${(-x).toFixed(1)}px)`]];
        const at = top => curve(top + rowHeight() / 2), shape = [innerWidth, at(0), height].join();
        const settled = p.shape === shape;
        if (!settled) parts[1][0].style.marginLeft = `${Math.max(0, at(-rowHeight()))}px`;     // the furthest it moves back, or a long name runs into it
        p.shape = shape;
        if (!window.ViewTimeline) return parts.forEach(([e, move]) => e.style.transform = move(at(y)));
        if (settled) return;
        p.moves?.forEach(m => m.cancel());
        // From just below the list to just above it, in steps short enough to look like the curve.
        const tops = Array.from({ length: 17 }, (_, i) => height - i / 16 * (height + p.offsetHeight)), timeline = new ViewTimeline({ subject: p });
        p.moves = parts.map(([e, move]) => e.animate({ transform: tops.map(top => move(at(top))) }, { timeline, fill: 'both' }));
    },
    panel(i) {
        const r = this.rows[i], p = document.createElement('button');
        p.type = 'button';
        p.className = 'panel';
        p.dataset.i = i;
        p.style.top = `${i * rowHeight()}px`;
        p.setAttribute('aria-current', String(r === this.picked));
        p.innerHTML = `<span class="bg">${artImg(r, 'card')}</span><span class="in"><span class="rank">${num(r.rank)}</span>${faces(r)}`
            + `<span class="who">${rowName(r)}</span><span class="value">${num(r.v)}</span></span>`;
        return p;
    },
    // Rows follow the slant of the picture's edge and bow out away from the middle.
    curve(height) {
        const top = $('carousel').offsetTop, start = innerWidth * .066 + 22, slope = innerWidth * .11 / innerHeight;
        return y => {
            const away = Math.min(1.4, Math.abs(y - height / 2) / (height / 2));
            return start - (y + top) * slope + away * away * 34;
        };
    },
    paint() {
        const r = this.picked, o = this.opt;
        paintScene(r);
        this.warmNext();
        const facts = o.facts(r).map(([label, value, note]) =>
            `<div><b>${value}</b><span>${label}${note ? `, ${note}` : ''}</span></div>`).join('');
        const info = `<div class="who-row">${faces(r)}<div class="place">${ordinal(r.rank)}<small>of ${num(o.total)}${o.where || ''}</small></div>`
            // A phone shows the picture above the list, so there has to be a way back down.
            + (this.rows.indexOf(r) > 2 ? '<button class="to-row" type="button" data-act="to-row"><span>↓ Show in list</span></button>' : '') + '</div>'
            + `<div class="mega${r.id3 ? ' three' : ''}">${rowLinks(r)}</div>`
            + `<div class="stats-row"><div class="main${num(r.v).length > 6 ? ' long' : ''}"><b>${num(r.v)}</b><span>${o.unit}</span></div>${facts}</div>`
            + mapLine(r, o.map);
        if (info !== this.info) {       // the same words again would be read out again
            $('info').innerHTML = this.info = info;
            this.fit();
        }
        for (const p of document.querySelectorAll('.panel')) p.setAttribute('aria-current', String(this.rows[p.dataset.i] === r));
    },
    // Once this picture is in, fetch the ones most likely to be picked next.
    warmNext() {
        if (phone()) return;        // nobody uses arrow keys there, and it is their mobile data
        const r = this.picked, img = document.querySelector('#poster .sharp');
        const go = () => { if (this.picked === r) [1, 2, -1].forEach(d => warm(this.rows[this.rows.indexOf(r) + d])); };
        if (!img || img.complete) go(); else img.addEventListener('load', go);
    },
    // The name takes the width it has: a short one gets loud, a long one still fits.
    fit() {
        const m = document.querySelector('.mega');
        if (!m) return;
        m.style.fontSize = '100px';
        const room = phone() ? innerWidth - 40 : innerWidth * .485;
        m.style.fontSize = `${Math.min(phone() ? m.classList.contains('three') ? 48 : 76 : innerHeight * .19, 100 * room / m.offsetWidth)}px`;
    },
    pick(i, focus) {
        if (!this.rows[i]) return;
        this.picked = this.rows[i];
        this.followed = i || searching() ? this.picked : null;
        this.paint();
        // On a phone the picture sits above the list, so a tap goes up to it.
        if (phone() && !focus) return scrollTo({ top: 0, behavior: glide() });
        // The keyboard needs the row to be there at once, so it does not wait for a scroll.
        this.reach(i, !focus);
        if (focus) document.querySelector(`.panel[data-i="${i}"]`)?.focus({ preventScroll: true });
    },
    // Bring a row to the middle. A long way is jumped, and only its end is scrolled.
    reach(i, smooth) {
        const scroller = phone() ? document.scrollingElement : $('carousel');
        const height = phone() ? innerHeight : scroller.clientHeight, row = rowHeight();
        const to = Math.max(0, scroller.scrollTop - this.offset() + i * row - (height - row) / 2);
        const far = to - scroller.scrollTop;
        if (!smooth) scroller.scrollTop = to;
        else {
            if (Math.abs(far) > height * 2) scroller.scrollTop = to - Math.sign(far) * height;
            scroller.scrollTo({ top: to, behavior: glide() });
        }
        this.draw();
    },
    jumpButton(offset) {
        const hidden = offset <= rowHeight() * 4;
        if ($('jump').hidden !== hidden) $('jump').hidden = hidden;
    },
};

$('jump').addEventListener('click', () => Stage.pick(0));
// On a phone the rows that match are below the screen.
$('q').addEventListener('input', () => { if (phone()) document.querySelector('.filters').scrollIntoView(); });
// Once per frame, however many scroll events there are.
let drawing = 0;
const drawSoon = () => { drawing ||= requestAnimationFrame(() => { drawing = 0; Stage.draw(); }); };
for (const target of [$('carousel'), window]) target.addEventListener('scroll', drawSoon, { passive: true });
let laidOut = rowHeight();
addEventListener('resize', () => {
    Stage.fit();
    if (laidOut === rowHeight()) return Stage.draw();
    laidOut = rowHeight();
    Stage.layout();
});
document.fonts.ready.then(() => Stage.fit());
$('carousel').addEventListener('click', e => { const p = e.target.closest('.panel'); if (p) Stage.pick(Number(p.dataset.i)); });
$('carousel').addEventListener('pointerover', e => { const p = e.pointerType === 'mouse' && e.target.closest('.panel'); if (p) warm(Stage.rows[p.dataset.i]); });
document.addEventListener('keydown', e => {
    if (e.ctrlKey || e.altKey || e.metaKey) return;     // those belong to the browser
    const last = Stage.rows.length - 1, i = Stage.rows.indexOf(Stage.picked);
    const to = { ArrowDown: i + 1, ArrowUp: i - 1, PageDown: i + 8, PageUp: i - 8, Home: 0, End: last }[e.key];
    if (to === undefined || last < 0 || e.target.closest('input, dialog')) return;
    e.preventDefault();
    Stage.pick(Math.min(last, Math.max(0, to)), true);
});
for (const d of document.querySelectorAll('dialog')) {
    let outside = false;        // where the press began: selecting text can end past the edge
    d.addEventListener('pointerdown', e => {
        const box = d.getBoundingClientRect();
        outside = e.clientX < box.left || e.clientX > box.right || e.clientY < box.top || e.clientY > box.bottom;
    });
    d.addEventListener('click', e => { if (e.target === d && outside || e.target.closest('[data-close]')) d.close(); });
}
