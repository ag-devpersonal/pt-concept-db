// Tidies the artist locations into "City, ST, USA" form and lets related artists share the most specific one.
//   node locations-clean.mjs
// Reads the raw locations (artist_locations, from locations.mjs / locations-mb.mjs) and writes artist_display,
// which albums.mjs prefers when it rebuilds the browser and artists.csv. Re-runnable: lookups are remembered.
//   1. states: for places in the USA, Canada, Australia and the UK the state / province / nation is added.
//      Wikidata artists get it from their exact birthplace record; other places are matched by name, and only
//      when one place of that name clearly stands out (Portland or Springfield stay without a state).
//   2. inheritance: an act whose name contains another artist's name ("James Brown & The Famous Flames" / "James Brown")
//      takes the more specific location of the two when the countries agree.
import { DatabaseSync } from 'node:sqlite';

const WD = 'https://query.wikidata.org/sparql';
const UA = 'album-metadata-script/1.0';
const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS wd_state (artist_id TEXT PRIMARY KEY, form TEXT, form_iso TEXT, born TEXT, born_iso TEXT);
  CREATE TABLE IF NOT EXISTS bare_place (name TEXT PRIMARY KEY, country TEXT, iso TEXT);
  CREATE TABLE IF NOT EXISTS place_state (city TEXT, country TEXT, iso TEXT, PRIMARY KEY (city, country));
  DROP TABLE IF EXISTS artist_display;
  CREATE TABLE artist_display (artist TEXT PRIMARY KEY, location TEXT, inherited_from TEXT);`);
try { db.exec('ALTER TABLE place_state ADD COLUMN found INTEGER'); } catch {}
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const tx = fn => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };

const COUNTRY = { 'United States': { q: 'Q30', iso: 'US', short: 'USA' }, 'Canada': { q: 'Q16', iso: 'CA', short: 'Canada' },
  'Australia': { q: 'Q408', iso: 'AU', short: 'Australia' }, 'United Kingdom': { q: 'Q145', iso: 'GB', short: 'UK' } };
const pairs = s => Object.fromEntries(s.split('|').map(p => p.split('=')));
const STATES = {
  US: pairs('Alabama=AL|Alaska=AK|Arizona=AZ|Arkansas=AR|California=CA|Colorado=CO|Connecticut=CT|Delaware=DE|Florida=FL|Georgia=GA|Hawaii=HI|Idaho=ID|Illinois=IL|Indiana=IN|Iowa=IA|Kansas=KS|Kentucky=KY|Louisiana=LA|Maine=ME|Maryland=MD|Massachusetts=MA|Michigan=MI|Minnesota=MN|Mississippi=MS|Missouri=MO|Montana=MT|Nebraska=NE|Nevada=NV|New Hampshire=NH|New Jersey=NJ|New Mexico=NM|New York=NY|North Carolina=NC|North Dakota=ND|Ohio=OH|Oklahoma=OK|Oregon=OR|Pennsylvania=PA|Rhode Island=RI|South Carolina=SC|South Dakota=SD|Tennessee=TN|Texas=TX|Utah=UT|Vermont=VT|Virginia=VA|Washington=WA|West Virginia=WV|Wisconsin=WI|Wyoming=WY|Puerto Rico=PR|District of Columbia=DC'),
  CA: pairs('Ontario=ON|Quebec=QC|Québec=QC|British Columbia=BC|Alberta=AB|Manitoba=MB|Saskatchewan=SK|Nova Scotia=NS|New Brunswick=NB|Newfoundland and Labrador=NL|Prince Edward Island=PE|Yukon=YT|Northwest Territories=NT|Nunavut=NU'),
  AU: pairs('New South Wales=NSW|Victoria=VIC|Queensland=QLD|Western Australia=WA|South Australia=SA|Tasmania=TAS|Australian Capital Territory=ACT|Northern Territory=NT'),
  GB: pairs('England=England|Scotland=Scotland|Wales=Wales|Northern Ireland=Northern Ireland'),
};
const GB_ISO = { ENG: 'England', SCT: 'Scotland', WLS: 'Wales', NIR: 'Northern Ireland' };
const ISO_FILTER = '^(US|CA|AU)-[A-Z]{2,3}$|^GB-(ENG|SCT|WLS|NIR)$';
/** "US-GA" -> "GA", "GB-ENG" -> "England" */
const stateOf = iso => { if (!iso) return null; const [c, s] = iso.split('-'); return c === 'GB' ? GB_ISO[s] ?? null : s; };

async function sparql(query, tries = 5) {
  for (let t = 0; t < tries; t++) {
    try {
      const res = await fetch(WD, { method: 'POST', signal: AbortSignal.timeout(90_000),
        headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/sparql-results+json', 'user-agent': UA },
        body: 'query=' + encodeURIComponent(query) });
      if (res.ok) return (await res.json()).results.bindings;
      await sleep(res.status === 429 ? 20_000 : 4000 * (t + 1));
    } catch { await sleep(4000 * (t + 1)); }
  }
  return null;
}

// ---------- the raw data ----------
// Each artist credit, its raw location, and (for credits located through Wikidata) the lead artist's Spotify ID.
const credits = db.prepare(`
  WITH c AS (SELECT a.artist, MAX(a.artist_popularity) pop, MIN(a.album_id) album_id
    FROM albums a WHERE a.removed IS NULL AND a.artist IS NOT NULL AND a.artist <> '' GROUP BY a.artist)
  SELECT c.artist, c.pop, l.location raw, x.artist_id, w.location wd
  FROM c LEFT JOIN artist_locations l USING (artist) LEFT JOIN album_artist x USING (album_id)
    LEFT JOIN artist_wd w ON w.artist_id = x.artist_id
  ORDER BY c.pop DESC`).all();

/** "Augusta, United States" -> { city, country }; a lone part is a country (or, failing that, a place). */
function parse(raw) {
  if (!raw) return null;
  const parts = raw.split(', ');
  const country = parts.pop();
  return { city: parts.join(', ') || null, state: null, country };
}

// ---------- 1a. states for Wikidata artists, from their exact place record ----------
async function wikidataStates() {
  const want = new Set();
  for (const c of credits) if (c.raw && c.raw === c.wd && COUNTRY[parse(c.raw).country] && parse(c.raw).city) want.add(c.artist_id);
  const have = new Set(db.prepare('SELECT artist_id FROM wd_state').all().map(r => r.artist_id));
  const todo = [...want].filter(id => !have.has(id));
  if (!todo.length) return;
  log(`[states] ${todo.length} Wikidata artists to check`);
  const put = db.prepare('INSERT OR REPLACE INTO wd_state VALUES (?, ?, ?, ?, ?)');
  for (let i = 0; i < todo.length; i += 150) {
    const ids = todo.slice(i, i + 150);
    const rows = await sparql(`SELECT ?sid ?formLabel ?formIso ?bornLabel ?bornIso WHERE {
      VALUES ?sid { ${ids.map(s => `"${s}"`).join(' ')} } ?a wdt:P1902 ?sid.
      OPTIONAL { ?a wdt:P740 ?form. OPTIONAL { ?form wdt:P131* ?fs. ?fs wdt:P300 ?formIso. FILTER(REGEX(?formIso, "${ISO_FILTER}")) } }
      OPTIONAL { ?a wdt:P19 ?born. OPTIONAL { ?born wdt:P131* ?bs. ?bs wdt:P300 ?bornIso. FILTER(REGEX(?bornIso, "${ISO_FILTER}")) } }
      SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`);
    if (!rows) { log('[states] a query failed; those artists are retried on the next run'); continue; }
    const got = new Map();
    for (const b of rows) {
      const r = got.get(b.sid.value) ?? {};
      r.form ??= b.formLabel?.value; r.formIso ??= b.formIso?.value; r.born ??= b.bornLabel?.value; r.bornIso ??= b.bornIso?.value;
      got.set(b.sid.value, r);
    }
    tx(() => { for (const id of ids) { const r = got.get(id) ?? {}; put.run(id, r.form ?? null, r.formIso ?? null, r.born ?? null, r.bornIso ?? null); } });
    log(`[states] ${Math.min(i + 150, todo.length)}/${todo.length}`);
    await sleep(800);
  }
}

// ---------- 1b. states for every other place, matched by name ----------
async function placeStates(list) {
  const have = new Set(db.prepare('SELECT city, country FROM place_state WHERE found IS NOT NULL').all().map(r => r.city + '|' + r.country));
  const put = db.prepare('INSERT OR REPLACE INTO place_state VALUES (?, ?, ?, ?)');
  for (const [country, info] of Object.entries(COUNTRY)) {
    const todo = [...new Set(list.filter(p => p.country === country).map(p => p.city))].filter(c => !have.has(c + '|' + country));
    if (!todo.length) continue;
    log(`[places] ${todo.length} place names in ${country} to match`);
    // A batch that fails is retried one name at a time; a name that still fails is recorded as unknown (-1) and left alone.
    const queue = []; for (let i = 0; i < todo.length; i += 25) queue.push(todo.slice(i, i + 25));
    let seen = 0;
    for (let names; (names = queue.shift());) {
      const i = seen; seen += names.length;
      const rows = await sparql(`SELECT ?name ?c ?iso ?links WHERE {
        VALUES ?name { ${names.map(n => JSON.stringify(n) + '@en').join(' ')} }
        ?c rdfs:label ?name; wdt:P17 wd:${info.q}; wikibase:sitelinks ?links; wdt:P131* ?s. ?s wdt:P300 ?iso.
        FILTER(REGEX(?iso, "${ISO_FILTER}")) }`, 2);
      if (!rows) {
        seen -= names.length;
        if (names.length > 1) queue.unshift(...names.map(n => [n])); else { put.run(names[0], country, null, -1); seen++; }
        continue;
      }
      // Per name: the best-known place in each state. A state is only assigned when one place clearly stands out.
      const by = new Map();
      for (const b of rows) {
        const m = by.get(b.name.value) ?? new Map(), n = Number(b.links.value);
        if (n > (m.get(b.iso.value) ?? -1)) m.set(b.iso.value, n);
        by.set(b.name.value, m);
      }
      tx(() => {
        for (const n of names) {
          const ranked = [...(by.get(n) ?? [])].sort((a, b) => b[1] - a[1]);
          const clear = ranked.length && (ranked.length === 1 || ranked[0][1] >= 2 * ranked[1][1]);
          put.run(n, country, clear ? ranked[0][0] : null, ranked.length);
        }
      });
      log(`[places] ${country}: ${seen}/${todo.length}`);
      await sleep(800);
    }
  }
}

// ---------- 1c. a lone place name with no country ("Berlin", "Los Angeles") ----------
const regionNames = new Intl.DisplayNames(['en'], { type: 'region' });
const COUNTRIES = new Set(['Czechia', 'Türkiye', 'Turkey', 'Russia', 'South Korea', 'Scotland', 'England', 'Wales', 'Northern Ireland']);
for (let a = 65; a <= 90; a++) for (let b = 65; b <= 90; b++) {
  const code = String.fromCharCode(a, b);
  try { const n = regionNames.of(code); if (n && n !== code) COUNTRIES.add(n); } catch {}
}
const ALL_STATES = Object.entries(STATES).flatMap(([iso, names]) => Object.keys(names).map(n => [n, iso]));
const countryOfIso = iso => Object.keys(COUNTRY).find(k => COUNTRY[k].iso === iso);

async function barePlaces(names) {
  const have = new Set(db.prepare('SELECT name FROM bare_place').all().map(r => r.name));
  const todo = [...new Set(names)].filter(n => !have.has(n));
  if (!todo.length) return;
  log(`[bare] ${todo.length} place names with no country to identify`);
  const put = db.prepare('INSERT OR REPLACE INTO bare_place VALUES (?, ?, ?)');
  for (let i = 0; i < todo.length; i += 15) {
    const part = todo.slice(i, i + 15);
    // MusicBrainz often has the local spelling (Wien, Köln, Milano), so a few languages are tried.
    const values = part.flatMap(n => ['en', 'de', 'fr', 'it', 'es'].map(l => JSON.stringify(n) + '@' + l)).join(' ');
    const rows = await sparql(`SELECT ?name ?c ?countryLabel ?iso ?links WHERE {
      VALUES ?name { ${values} }
      ?c rdfs:label ?name; wdt:P17 ?country; wdt:P1082 ?pop; wikibase:sitelinks ?links.
      OPTIONAL { ?c wdt:P131* ?s. ?s wdt:P300 ?iso. FILTER(REGEX(?iso, "${ISO_FILTER}")) }
      SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`);
    if (!rows) { log('[bare] a query failed; those names are retried on the next run'); continue; }
    const best = new Map();
    for (const b of rows) {
      const n = b.name.value, links = Number(b.links.value), cur = best.get(n);
      if (!cur || links > cur.links) best.set(n, { links, country: b.countryLabel?.value, iso: b.iso?.value ?? null });
    }
    tx(() => { for (const n of part) { const r = best.get(n); put.run(n, r && !/^Qd+$/.test(r.country ?? 'Q0') ? r.country : null, r?.iso ?? null); } });
    log(`[bare] ${Math.min(i + 15, todo.length)}/${todo.length}`);
    await sleep(800);
  }
}

await wikidataStates();
const wdState = new Map(db.prepare('SELECT * FROM wd_state').all().map(r => [r.artist_id, r]));

// First pass: structure every location, using the exact Wikidata state where there is one.
const byName = [];
for (const c of credits) {
  const p = c.loc = parse(c.raw);
  if (!p) continue;
  if (!p.city && !COUNTRIES.has(p.country)) {
    // Not a country: a state ("California"), or a city on its own, which is identified below.
    const st = p.country === 'New York' ? null : ALL_STATES.find(([n]) => n === p.country);
    if (st) { p.city = p.country; p.country = countryOfIso(st[1]); }
    else if (p.country === 'New York' || p.country === 'New York City') { p.city = p.country; p.country = 'United States'; }
    else { c.bare = p.country; continue; }
  }
  if (['England', 'Scotland', 'Wales', 'Northern Ireland'].includes(p.country) && !p.city) { p.state = p.country; p.country = 'United Kingdom'; continue; }
  const info = COUNTRY[p.country];
  if (!info) continue;
  if (!p.city) continue;
  const names = STATES[info.iso];
  if (p.city === 'Washington, D.C.') { p.city = 'Washington'; p.state = 'DC'; continue; }
  // "California, United States" is a state, not a city. New York is read as the city.
  if (names[p.city] && p.city !== 'New York') { p.state = names[p.city]; p.city = null; continue; }
  if (p.city === 'New York' || p.city === 'New York City') { p.city = 'New York'; p.state = 'NY'; continue; }
  const w = c.raw === c.wd ? wdState.get(c.artist_id) : null;
  if (w) { p.state = stateOf(w.form && w.form === p.city ? w.form_iso : w.born_iso ?? w.form_iso); }
  if (!p.state) byName.push(p);
}
await barePlaces(credits.filter(c => c.bare).map(c => c.bare));
const bare = new Map(db.prepare('SELECT * FROM bare_place').all().map(r => [r.name, r]));
let bareFixed = 0;
for (const c of credits) {
  if (!c.bare) continue;
  const r = bare.get(c.bare);
  if (r?.country) { c.loc = { city: c.bare, state: stateOf(r.iso), country: r.country }; bareFixed++; }
}
log(`[bare] ${bareFixed} lone place names given a country`);
await placeStates(byName);
const placeState = new Map(db.prepare('SELECT * FROM place_state').all().map(r => [r.city + '|' + r.country, r]));
let dropped = 0;
for (const p of byName) {
  const r = placeState.get(p.city + '|' + p.country);
  p.state = stateOf(r?.iso);
  // No place of that name in the country: the city is a birthplace abroad paired with the artist's country. Keep the country.
  if (r && r.found === 0) { p.city = null; dropped++; }
}
log(`[places] ${dropped} cities dropped because no such place exists in the artist's country`);

// ---------- 2. inheritance between related artists ----------
const level = p => !p ? 0 : p.city ? 3 : p.state ? 2 : 1;
const norm = s => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim().replace(/^the /, '');
const SPLIT = /\s*(?:,|&|\+|\/|\band\b|\bwith\b|\bfeat\.?|\bfeaturing\b|\bvs\.?|\by\b|\bx\b)\s*/i;
const index = new Map();
for (const c of credits) { const k = norm(c.artist); if (k && !index.has(k)) index.set(k, c); }
// Related pairs: [the longer credit, the artist named inside it, whether that artist leads the credit]
const related = [];
for (const c of credits) {
  // Names in a comma list are taken as they are. Inside one of them ("X & The Ys", "X with Orchestra") only names of
  // two or more words count, and only such an act passes its location back up to the artist who leads it.
  const list = c.artist.split(/s*,s*/).filter(Boolean);
  const pieces = [];
  list.forEach((part, i) => {
    pieces.push([norm(part), false]);
    const sub = part.split(SPLIT).map(norm).filter(Boolean);
    if (sub.length > 1) sub.forEach((s, j) => { if (s.split(' ').length >= 2) pieces.push([s, list.length === 1 && j === 0]); });
  });
  if (pieces.length > 1) {
    for (const [s, up] of pieces) { const o = index.get(s); if (o && o !== c) related.push([c, o, up]); }
  } else {
    // "The Jimi Hendrix Experience" / "Dave Matthews Band": a full name of two or more words inside a longer name.
    const words = norm(c.artist).split(' ');
    for (let n = words.length - 1; n >= 2; n--) for (let i = 0; i + n <= words.length; i++) {
      const s = words.slice(i, i + n).join(' ');
      const o = s.length >= 8 ? index.get(s) : null;
      if (o && o !== c) related.push([c, o, true]);
    }
  }
}
const composers = new Set(db.prepare('SELECT name FROM mb_artist WHERE composer = 1').all().map(r => norm(r.name)));
// Two locations agree when nothing known about one contradicts the other (same country, and same state if both have one).
const agree = (a, b) => !a || !b || (a.country === b.country && (!a.state || !b.state || a.state === b.state));
let inherited = 0;
const take = (to, from) => {
  if (!from.loc || !agree(to.loc, from.loc) || composers.has(norm(from.artist))) return;
  const sameCity = to.loc && to.loc.city && to.loc.city === from.loc.city && !to.loc.state && from.loc.state;
  if (level(from.loc) > level(to.loc) || sameCity) { to.loc = { ...from.loc }; to.from = from.from ?? from.artist; inherited++; }
};
// The named artist first learns from acts they lead, then every act learns from the artists named in it.
for (const [c, o, lead] of related) if (lead) take(o, c);
for (const [c, o] of related) take(c, o);

// ---------- write ----------
const format = p => {
  const info = COUNTRY[p.country];
  return [p.city, p.state, info ? info.short : p.country].filter(Boolean).join(', ');
};
const put = db.prepare('INSERT OR REPLACE INTO artist_display VALUES (?, ?, ?)');
let n = 0, withState = 0, cityNoState = 0;
tx(() => {
  for (const c of credits) {
    if (!c.loc) continue;
    put.run(c.artist, format(c.loc), c.from ?? null); n++;
    if (COUNTRY[c.loc.country]) { if (c.loc.state) withState++; else if (c.loc.city) cityNoState++; }
  }
});
log(`[done] ${n} of ${credits.length} artists have a location; ${withState} carry a state, ${cityNoState} have a city whose state could not be settled, ${inherited} inherited a more specific location`);
db.close();
