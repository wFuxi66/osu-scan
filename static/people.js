// Shared by every page: names, numbers, pictures and rows of buttons.
const $ = id => document.getElementById(id);
const PAGE = JSON.parse($('page').textContent);     // what the server wrote into this page
const whole = new Intl.NumberFormat('en-US');       // much faster than toLocaleString
const num = n => whole.format(n || 0);
// The phone layout. Asking for innerWidth would lay the page out again each time.
const narrow = matchMedia('(max-width: 1199px)');
const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
const ordinal = n => num(n) + (n % 100 > 10 && n % 100 < 14 ? 'th' : ['th', 'st', 'nd', 'rd'][n % 10] || 'th');
const ESCAPES = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' };
const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ESCAPES[c]);

// Stand-ins for a name. They carry the person's own id: a real player is called Unknown_player.
const isGone = (id, name) => name === `User_${id}`;          // restricted or deleted: there is no profile to link to
const isUnread = (id, name) => name === `Unknown_${id}`;     // not read yet, so it keeps its link
const plainName = (id, name) => isGone(id, name) ? 'Restricted account' : isUnread(id, name) ? 'unknown mapper' : esc(name);
const nameLink = (id, name) => isGone(id, name)
    ? `<span class="gone">${plainName(id, name)}</span>`
    : `<a href="https://osu.ppy.sh/users/${id}" target="_blank" rel="noopener">${plainName(id, name)}</a>`;

// A row is one person { id, name }, or two or three { id, name1, id2, name2, id3, name3 }. `art` is the
// set behind them as [set id, title, artist]: their most played one, or in a scan the most played one they share.
const members = (r, one) => !r.id2 ? [one(r.id, r.name)] : [one(r.id, r.name1), one(r.id2, r.name2), ...(r.id3 ? [one(r.id3, r.name3)] : [])];
// The line break only shows where the style asks for it (.three): elsewhere it is a space.
const naming = (r, one) => members(r, one).join(' ×\n');
const rowName = r => naming(r, plainName);
const rowLinks = r => naming(r, nameLink);
// The initial sits underneath, so a missing avatar degrades to a letter, not an empty tile.
const face = (id, name) => `<span class="face" aria-hidden="true">${isGone(id, name) || isUnread(id, name) ? '?' : esc((name || '?').trim().charAt(0).toUpperCase())}`
    + `<img src="https://a.ppy.sh/${id}" alt="" loading="lazy" decoding="async"></span>`;
const faces = r => r.id2 ? `<span class="duo-face">${members(r, face).join('')}</span>` : face(r.id, r.name);

const cover = (r, size) => `https://assets.ppy.sh/beatmaps/${r.art[0]}/covers/${size}.jpg`;
// Map art where there is some, the person's own avatar out of focus where there is not.
function artImg(r, size, extra = '') {
    const avatar = `https://a.ppy.sh/${r.id}`;
    return r.art
        ? `<img src="${cover(r, size)}" alt="" decoding="async" ${extra} data-instead="${avatar}">`
        : `<img class="soft" src="${avatar}" alt="" decoding="async" loading="lazy">`;
}
// The small picture shows at once, out of focus; the full one fades in over it.
const sharpImg = (r, extra = '') => r.art ? `<img class="sharp" src="${cover(r, 'fullsize')}" alt="" ${extra}>` : '';
// These events do not bubble, but they can be caught on the way down.
document.addEventListener('load', ({ target: img }) => {
    if (!img.matches?.('.sharp')) return;
    img.classList.add('ready');
    // Hidden now, but its blur would still be worked out while the page scrolls.
    if (img.parentElement.id === 'poster') setTimeout(() => img.previousElementSibling?.remove(), 600);
}, true);
document.addEventListener('error', ({ target: img }) => {
    if (img.tagName !== 'IMG') return;
    if (!img.dataset.instead) return img.remove();
    img.className = 'soft';
    img.src = img.dataset.instead;
    delete img.dataset.instead;
}, true);

// Fades a picture in over the one before it, which then goes.
function layOver(box, layer) {
    layer.classList.add('over');
    layer.onanimationend = () => { while (layer.previousSibling) layer.previousSibling.remove(); };
    box.append(layer);
}

// The background is blurred once, small, and stretched. A CSS blur is worked out again and again while a phone scrolls.
function paintBackdrop(r, over) {
    const canvas = document.createElement('canvas'), at = canvas.getContext('2d'), img = new Image();
    canvas.width = 96;
    canvas.height = Math.round(96 * innerHeight / innerWidth);
    const { width, height } = canvas;
    img.onload = () => {
        if (painted !== keyOf(r)) return;
        const scale = Math.max(width / img.naturalWidth, height / img.naturalHeight) * 1.08;
        const w = img.naturalWidth * scale, h = img.naturalHeight * scale;
        at.filter = `blur(${16 * width / innerWidth}px) saturate(1.25)`;
        at.drawImage(img, (width - w) / 2, (height - h) / 2, w, h);
        if (over) layOver($('backdrop'), canvas); else $('backdrop').replaceChildren(canvas);
    };
    const avatar = `https://a.ppy.sh/${r.id}`;
    img.onerror = () => { img.onerror = null; img.src = avatar; };
    img.src = r.art ? cover(r, 'card') : avatar;
}

const keyOf = r => r && `${r.art?.[0]}:${r.art ? '' : r.id}`;
let painted = null;
// `loaded` is the full picture when it is already here: it fades in over the one on screen.
function paintScene(r, loaded) {
    const key = keyOf(r);
    if (key === painted) return;        // the same picture again would only blink
    painted = key;
    if (r) paintBackdrop(r, loaded); else $('backdrop').innerHTML = '';
    if (loaded) return layOver($('poster'), loaded);
    $('poster').innerHTML = r ? artImg(r, 'card', 'class="preview"') + sharpImg(r, 'fetchpriority="high"') : '';
}

const day = (s, extra = {}) => new Date(s).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', timeZone: 'UTC', ...extra });
// A year is over once an update has run in a later one.
const isOver = year => Boolean(PAGE.updated) && new Date(PAGE.updated).getUTCFullYear() > year;
const getJSON = url => fetch(url).then(r => r.ok ? r.json() : Promise.reject(r.status));

// The big files come from a copy elsewhere (MIRROR in app.py). If it lacks one, fails, takes PATIENCE ms
// to begin to answer or then sends nothing for STALLED ms, our own server has the same file.
const MIRROR = document.documentElement.dataset.mirror, PATIENCE = 4000, STALLED = 15000;
async function getFile(url) {
    if (MIRROR) {
        const slow = new AbortController();
        let timer;
        const allow = ms => { clearTimeout(timer); timer = setTimeout(() => slow.abort(), ms); };
        allow(PATIENCE);
        try {
            const answer = await fetch(MIRROR + url, { signal: slow.signal });
            allow(STALLED);
            // Every piece starts the wait again: a slow phone may take as long as it needs.
            const pieces = new TransformStream({ transform(piece, out) { allow(STALLED); out.enqueue(piece); } });
            if (answer.ok) return await new Response(answer.body.pipeThrough(pieces)).json();
        } catch { } finally { clearTimeout(timer); }
    }
    return getJSON(url);
}
