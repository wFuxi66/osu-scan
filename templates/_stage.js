    {% include '_people.js' %}

    // Song select: whoever is picked fills the left of the screen, the list runs down the right.
    const ROW = 77;             // a panel and its gap, as in style.css
    const BATCH = 50;
    const phone = () => innerWidth <= 860;

    // Equal figures share a rank.
    function rankAll(rows) {
        rows.sort((a, b) => b.v - a.v || String(a.name).localeCompare(b.name));
        rows.forEach((r, i) => r.rank = i && r.v === rows[i - 1].v ? rows[i - 1].rank : i + 1);
        return rows;
    }
    const matching = (rows, query) => query ? rows.filter(r => r.name.toLowerCase().includes(query)) : rows;

    const warmed = new Set();
    function warm(r) {
        if (!r?.art || warmed.has(r.art[0]) || navigator.connection?.saveData) return;
        warmed.add(r.art[0]);
        new Image().src = cover(r, 'fullsize');
    }

    const mapLine = r => r.art
        ? `<p class="mapline">Most played map: <a href="https://osu.ppy.sh/beatmapsets/${r.art[0]}" target="_blank" rel="noopener">${esc(r.art[2])} - ${esc(r.art[1])}</a></p>` : '';

    const Stage = {
        rows: [], shown: 0, picked: null, opt: {},

        // opt: { unit, total, where, facts(row) -> [[label, value, note]], empty }
        show(rows, opt) {
            const same = (a, b) => a.id === b.id && a.id2 === b.id2 && a.mode === b.mode;
            this.rows = rows; this.opt = opt; this.shown = 0;
            this.picked = (this.picked && rows.find(r => same(r, this.picked))) || rows[0] || null;
            const list = $('carousel');
            list.innerHTML = '';
            list.scrollTop = 0;
            if (!rows.length) return this.message(opt.empty);
            this.more(true);
            this.paint();
            const i = rows.indexOf(this.picked);
            if (i && !phone()) this.pick(i);
            this.curve();
        },
        message(html) {
            this.rows = [];
            $('carousel').innerHTML = `<div class="none">${html}</div>`;
            $('info').innerHTML = '';
            paintScene(null);
        },
        more(force) {
            const list = $('carousel');
            const near = phone() ? scrollY + innerHeight * 2 >= document.body.scrollHeight
                : list.scrollTop + list.clientHeight * 2 >= list.scrollHeight;
            if (this.shown >= this.rows.length || !(force || near)) return;
            list.insertAdjacentHTML('beforeend', this.rows.slice(this.shown, this.shown + BATCH).map((r, i) =>
                `<button class="panel" type="button" data-i="${this.shown + i}"><span class="bg">${artImg(r, 'card', 'loading="lazy"')}</span>`
                + `<span class="in"><span class="rank">${r.rank}</span>${faces(r)}<span class="who">${rowName(r)}</span>`
                + `<span class="value">${num(r.v)}</span></span></button>`).join(''));
            this.shown = Math.min(this.rows.length, this.shown + BATCH);
            this.curve();
        },
        paint() {
            const r = this.picked, o = this.opt;
            paintScene(r);
            this.warmNext();
            const facts = o.facts(r).map(([label, value, note]) =>
                `<div><b>${value}</b><span>${label}${note ? `, ${note}` : ''}</span></div>`).join('');
            $('info').innerHTML = `<div class="who-row">${faces(r)}<div class="place">${ordinal(r.rank)}<small>of ${num(o.total)}${o.where || ''}</small></div></div>`
                + `<div class="mega">${rowLinks(r)}</div>`
                + `<div class="stats-row"><div class="main${num(r.v).length > 6 ? ' long' : ''}"><b>${num(r.v)}</b><span>${o.unit}</span></div>${facts}</div>`
                + (r.id2 ? '' : mapLine(r));
            this.fit();
            for (const p of $('carousel').children) p.setAttribute('aria-current', String(this.rows[p.dataset.i] === r));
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
            while (i >= this.shown) this.more(true);
            this.picked = this.rows[i];
            this.paint();
            const list = $('carousel');
            if (focus) list.children[i].focus({ preventScroll: true });
            if (!phone()) list.scrollTo({ top: i * ROW - list.clientHeight / 2 + ROW, behavior: 'smooth' });
            else if (focus) list.children[i].scrollIntoView({ block: 'nearest' });
            else scrollTo({ top: 0, behavior: 'smooth' });
        },
        // Rows follow the slant of the picture's edge and bow out away from the middle.
        curve() {
            const list = $('carousel');
            if (phone() || !this.rows.length) return;
            const height = list.clientHeight, slope = innerWidth * .11 / innerHeight;
            const first = Math.max(0, Math.floor(list.scrollTop / ROW) - 2);
            for (const p of [...list.children].slice(first, first + Math.ceil(height / ROW) + 5)) {
                const y = p.dataset.i * ROW + 49 - list.scrollTop, away = (y - height / 2) / (height / 2);
                p.style.setProperty('--c', `${(innerWidth * .066 - (y + list.offsetTop) * slope + away * away * 34 + 22).toFixed(1)}px`);
            }
        },
    };

    $('carousel').addEventListener('scroll', () => { Stage.curve(); Stage.more(); }, { passive: true });
    addEventListener('scroll', () => { if (phone()) Stage.more(); }, { passive: true });
    for (const ready of [f => addEventListener('resize', f), f => document.fonts.ready.then(f)]) ready(() => { Stage.fit(); Stage.curve(); });
    $('carousel').addEventListener('click', e => { const p = e.target.closest('.panel'); if (p) Stage.pick(Number(p.dataset.i)); });
    $('carousel').addEventListener('pointerover', e => { const p = e.target.closest('.panel'); if (p) warm(Stage.rows[p.dataset.i]); });
    document.addEventListener('keydown', e => {
        const step = { ArrowDown: 1, ArrowUp: -1 }[e.key];
        if (!step || !Stage.rows.length || e.target.closest('input, dialog')) return;
        e.preventDefault();
        Stage.pick(Stage.rows.indexOf(Stage.picked) + step, true);
    });
    for (const d of document.querySelectorAll('dialog')) d.addEventListener('click', e => { if (e.target === d || e.target.closest('[data-close]')) d.close(); });
