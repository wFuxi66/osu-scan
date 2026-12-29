    // Shared by every page. Included rather than served, so it can never be a day-old cached copy.
    const $ = id => document.getElementById(id);
    const num = n => (n || 0).toLocaleString('en-US');
    const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
    const ordinal = n => num(n) + (n % 100 > 10 && n % 100 < 14 ? 'th' : ['th', 'st', 'nd', 'rd'][n % 10] || 'th');
    const ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' };
    const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ESCAPES[c]);
    const sumModes = by => Object.values(by || {}).reduce((a, b) => a + b, 0);

    // A restricted or deleted account comes back as a placeholder; there is no profile to link to.
    const GONE = /^(User_\d+|ID:\d+)$/;
    // A name the scan never managed to read. That is not a restriction, so it keeps its link.
    const UNKNOWN = /^Unknown_\d+$/;
    const plainName = name => GONE.test(name) ? 'Restricted account' : UNKNOWN.test(name) ? 'unknown mapper' : esc(name);
    const nameLink = (id, name) => GONE.test(name)
        ? `<span class="gone">${plainName(name)}</span>`
        : `<a href="https://osu.ppy.sh/users/${id}" target="_blank" rel="noopener">${plainName(name)}</a>`;

    // A row is one person { id, name }, or a pair { id, name1, id2, name2 }. `art` is their
    // most played set as [set id, title, artist], when they have one.
    const naming = (r, one) => r.id2 ? `${one(r.id, r.name1)} × ${one(r.id2, r.name2)}` : one(r.id, r.name);
    const rowName = r => naming(r, (id, name) => plainName(name));
    const rowLinks = r => naming(r, nameLink);
    // The initial sits underneath, so a missing avatar degrades to a letter, not an empty tile.
    const face = (id, name) => `<span class="face">${GONE.test(name) || UNKNOWN.test(name) ? '?' : esc((name || '?').trim().charAt(0).toUpperCase())}`
        + `<img src="https://a.ppy.sh/${id}" alt="" loading="lazy" decoding="async" onerror="this.remove()"></span>`;
    const faces = r => r.id2 ? `<span class="duo-face">${face(r.id, r.name1)}${face(r.id2, r.name2)}</span>` : face(r.id, r.name);

    const MODES = [['all', 'All'], ['osu', 'osu!'], ['taiko', 'Taiko'], ['catch', 'Catch'], ['mania', 'Mania']];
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

    // One row of choices: [[key, label], ...], with `icon` drawing something before the label.
    const choices = (items, picked, icon = () => '') => items.map(([k, label]) =>
        `<button type="button" data-k="${k}" aria-pressed="${k === picked}" title="${label}">${icon(k)}<span>${label}</span></button>`).join('');
    const tabs = (items, picked) => items.map(([k, label]) =>
        `<button type="button" role="tab" data-k="${k}" aria-selected="${k === picked}"><span>${label}</span></button>`).join('');
    // Redrawing a row of buttons must not take the keyboard's place on it away.
    function redraw(id, html) {
        const held = $(id).contains(document.activeElement) ? document.activeElement.dataset.k : null;
        $(id).innerHTML = html;
        if (held !== null) $(id).querySelector(`[data-k="${held}"]`)?.focus({ preventScroll: true });
    }
    const onPick = (id, use) => $(id).addEventListener('click', e => {
        const b = e.target.closest('button');
        if (b) use(b.dataset.k);
    });

    const cover = (r, size) => `https://assets.ppy.sh/beatmaps/${r.art[0]}/covers/${size}.jpg`;
    // Map art where there is some, the person's own avatar out of focus where there is not.
    function artImg(r, size, extra = '') {
        const avatar = `https://a.ppy.sh/${r.id}`;
        return r.art
            ? `<img src="${cover(r, size)}" alt="" decoding="async" ${extra} onerror="this.onerror=()=>this.remove();this.className='soft';this.src='${avatar}'">`
            : `<img class="soft" src="${avatar}" alt="" decoding="async" loading="lazy" onerror="this.remove()">`;
    }
    // The small picture shows at once, out of focus; the full one fades in over it.
    const sharpImg = (r, extra = '') => r.art
        ? `<img class="sharp" src="${cover(r, 'fullsize')}" alt="" ${extra} onload="this.classList.add('ready')" onerror="this.remove()">` : '';
    let painted = null;
    function paintScene(r) {
        const key = r && `${r.art?.[0]}:${r.art ? '' : r.id}`;
        if (key === painted) return;        // the same picture again would only blink
        painted = key;
        $('backdrop').innerHTML = r ? artImg(r, 'card') : '';
        $('poster').innerHTML = r ? artImg(r, 'card', 'class="preview"') + sharpImg(r, 'fetchpriority="high"') : '';
    }

    // Scan stamps are UTC, but the older ones do not say so.
    const stamp = s => new Date(s + (/Z$|[+-]\d\d:\d\d$/.test(s) ? '' : 'Z'));
    const day = (s, extra = {}) => stamp(s).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC', ...extra });
    const getJSON = url => fetch(url).then(r => r.ok ? r.json() : Promise.reject(r.status));
