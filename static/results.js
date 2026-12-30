// The people one scan found.
const ROWS = rankAll(PAGE.rows);

function show(query) {
    Stage.show(matching(ROWS, query), {
        unit: PAGE.unit, total: ROWS.length, map: PAGE.map,
        facts: r => [
            ...(r.last ? [['latest set', day(r.last, { month: 'short', year: 'numeric' })]] : []),
            ...(PAGE.loved && r.loved ? [['of them loved', num(r.loved)]] : []),
        ],
        empty: query ? nobody(query) : [esc(PAGE.empty)],
    });
}
show('');
document.querySelector('.filters').hidden = !ROWS.length;
$('q').oninput = e => show(e.target.value.trim().toLowerCase());
