    {% include '_people.js' %}

    // Song select: whoever is picked fills the left of the screen, the list runs down the right.
    const phone = () => innerWidth <= 860;
    const rowHeight = () => phone() ? 71 : 77;      // a panel and its gap, as in style.css

    // Equal figures share a rank.
    function rankAll(rows) {
        rows.sort((a, b) => b.v - a.v || String(a.name).localeCompare(b.name));
        rows.forEach((r, i) => r.rank = i && r.v === rows[i - 1].v ? rows[i - 1].rank : i + 1);
        return rows;
    }
    const matching = (rows, query) => query ? rows.filter(r => r.name.toLowerCase().includes(query)) : rows;
    const nobody = (query, mode = 'all') => `Nobody ${mode === 'all' ? 'here' : `in ${MODE_NAMES[mode]}`} matches <b>${esc(query)}</b>.`
        + (mode === 'all' ? '' : ' <button class="btn main" type="button" onclick="document.querySelector(\'#mode [data-k=all]\').click()">Search all modes</button>');

    const warmed = new Set();
    function warm(r) {
        if (!r?.art || warmed.has(r.art[0]) || navigator.connection?.saveData) return;
        warmed.add(r.art[0]);
        new Image().src = cover(r, 'fullsize');
    }

    const mapLine = r => r.art
        ? `<p class="mapline">Most played map: <a href="https://osu.ppy.sh/beatmapsets/${r.art[0]}" target="_blank" rel="noopener">${esc(r.art[2])} - ${esc(r.art[1])}</a></p>` : '';

    const Stage = {
        rows: [], picked: null, opt: {},

        // opt: { unit, total, where, facts(row) -> [[label, value, note]], empty }
        show(rows, opt) {
            const same = (a, b) => a.id === b.id && a.id2 === b.id2 && a.mode === b.mode;
            this.rows = rows; this.opt = opt;
            this.picked = (this.picked && rows.find(r => same(r, this.picked))) || rows[0] || null;
            if (!rows.length) return this.message(opt.empty);
            $('carousel').innerHTML = '<div class="track"></div>';
            this.paint();
            this.layout();
            // Whoever was on screen stays on screen, wherever they stand on this board.
            if (!phone()) this.reach(rows.indexOf(this.picked));
        },
        message(html) {
            this.rows = [];
            $('carousel').innerHTML = `<div class="none">${html}</div>`;
            $('info').innerHTML = '';
            paintScene(null);
            this.jumpButton();
        },
        layout() {
            const track = document.querySelector('.track');
            if (!track) return;
            track.style.height = `${this.rows.length * rowHeight()}px`;
            track.innerHTML = '';
            this.draw();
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
            const first = Math.max(0, Math.floor(offset / row) - 4);
            const last = Math.min(this.rows.length - 1, Math.ceil((offset + height) / row) + 4);
            const drawn = new Map();
            for (const p of [...track.children]) {
                const i = Number(p.dataset.i);
                if ((i < first || i > last) && p !== document.activeElement) p.remove(); else drawn.set(i, p);
            }
            for (let i = first; i <= last; i++) {
                let p = drawn.get(i);
                if (!p) {
                    p = this.panel(i);
                    track.insertBefore(p, [...track.children].find(c => c.dataset.i > i) || null);
                }
                if (!phone()) p.style.setProperty('--c', `${this.curve(i * row + row / 2 - offset, height).toFixed(1)}px`);
            }
            this.jumpButton();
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
        curve(y, height) {
            const away = Math.min(1.4, Math.abs(y - height / 2) / (height / 2)), slope = innerWidth * .11 / innerHeight;
            return innerWidth * .066 - (y + $('carousel').offsetTop) * slope + away * away * 34 + 22;
        },
        paint() {
            const r = this.picked, o = this.opt;
            paintScene(r);
            this.warmNext();
            const facts = o.facts(r).map(([label, value, note]) =>
                `<div><b>${value}</b><span>${label}${note ? `, ${note}` : ''}</span></div>`).join('');
            $('info').innerHTML = `<div class="who-row">${faces(r)}<div class="place">${ordinal(r.rank)}<small>of ${num(o.total)}${o.where || ''}</small></div>`
                // A phone shows the picture above the list, so there has to be a way back down.
                + (this.rows.indexOf(r) > 2 ? '<button class="to-row" type="button" onclick="Stage.reach(Stage.rows.indexOf(Stage.picked), true)"><span>↓ Show in list</span></button>' : '') + '</div>'
                + `<div class="mega">${rowLinks(r)}</div>`
                + `<div class="stats-row"><div class="main${num(r.v).length > 6 ? ' long' : ''}"><b>${num(r.v)}</b><span>${o.unit}</span></div>${facts}</div>`
                + (r.id2 ? '' : mapLine(r));
            this.fit();
            for (const p of document.querySelectorAll('.panel')) p.setAttribute('aria-current', String(this.rows[p.dataset.i] === r));
        },
        // Once this picture is in, fetch the ones most likely to be picked next.
        warmNext() {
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
            m.style.fontSize = `${Math.min(phone() ? 76 : innerHeight * .19, 100 * room / m.offsetWidth)}px`;
        },
        pick(i, focus) {
            if (!this.rows[i]) return;
            this.picked = this.rows[i];
            this.paint();
            // On a phone the picture sits above the list, so a tap goes up to it.
            if (phone() && !focus) return scrollTo({ top: 0, behavior: 'smooth' });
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
                scroller.scrollTo({ top: to, behavior: 'smooth' });
            }
            this.draw();
        },
        jumpButton() {
            $('jump').hidden = !this.rows.length || this.offset() <= rowHeight() * 4;
        },
    };

    $('jump').addEventListener('click', () => Stage.pick(0));
    for (const target of [$('carousel'), window]) target.addEventListener('scroll', () => Stage.draw(), { passive: true });
    let laidOut = rowHeight();
    addEventListener('resize', () => {
        Stage.fit();
        if (laidOut === rowHeight()) return Stage.draw();
        laidOut = rowHeight();
        Stage.layout();
    });
    document.fonts.ready.then(() => Stage.fit());
    $('carousel').addEventListener('click', e => { const p = e.target.closest('.panel'); if (p) Stage.pick(Number(p.dataset.i)); });
    $('carousel').addEventListener('pointerover', e => { const p = e.target.closest('.panel'); if (p) warm(Stage.rows[p.dataset.i]); });
    document.addEventListener('keydown', e => {
        const last = Stage.rows.length - 1, i = Stage.rows.indexOf(Stage.picked);
        const to = { ArrowDown: i + 1, ArrowUp: i - 1, PageDown: i + 8, PageUp: i - 8, Home: 0, End: last }[e.key];
        if (to === undefined || last < 0 || e.target.closest('input, dialog')) return;
        e.preventDefault();
        Stage.pick(Math.min(last, Math.max(0, to)), true);
    });
    for (const d of document.querySelectorAll('dialog')) d.addEventListener('click', e => { if (e.target === d || e.target.closest('[data-close]')) d.close(); });
