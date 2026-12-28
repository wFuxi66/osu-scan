    // Shared by every board. Included rather than served, so it can never be a day-old cached copy.
    const MODES = [['all', 'All'], ['osu', 'osu!'], ['taiko', 'Taiko'], ['catch', 'Catch'], ['mania', 'Mania']];
    const num = n => (n || 0).toLocaleString('en-US');

    // A restricted or deleted account comes back as a placeholder; there is no profile to link to.
    const GONE = /^(User_\d+|ID:\d+)$/;
    // A name the scan never managed to read. That is not a restriction, so it keeps its link.
    const UNKNOWN = /^Unknown_\d+$/;
    const nameCell = (id, name) => GONE.test(name)
        ? '<a class="gone">Restricted account</a>'
        : UNKNOWN.test(name)
        ? `<a href="https://osu.ppy.sh/users/${id}" target="_blank" rel="noopener">unknown mapper</a>`
        : `<a href="https://osu.ppy.sh/users/${id}" target="_blank" rel="noopener">${esc(name)}</a>`;

    const ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' };
    // A DOM node per name was fine at a handful of rows; the duo board builds 36,000 of
    // them before it can show fifty.
    const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ESCAPES[c]);

    // The initial sits underneath, so a missing avatar degrades to a letter, not an empty tile.
    const face = (id, name, cls) =>
        `<span class="${cls}">${GONE.test(name) || UNKNOWN.test(name) ? '?' : esc((name || '?').trim().charAt(0).toUpperCase())}`
        + `<img src="https://a.ppy.sh/${id}" alt="" loading="lazy" decoding="async"`
        + ` onerror="this.remove()"></span>`;

    // The mode logos read at a glance the way four coloured dots never did.
    const MODE_NAMES = { osu: 'osu!', taiko: 'Taiko', catch: 'Catch', fruits: 'Catch', mania: 'Mania' };
    const glyph = m => `<i class="mode-icon ${m}" title="${MODE_NAMES[m] || m}"></i>`;
