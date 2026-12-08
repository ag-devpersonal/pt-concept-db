// Turns the raw artist locations into consistent "City, ST, Country" values and writes artist_display,
// which albums.mjs uses for the Artists tab and artists.csv.
//   node locations-resolve.mjs        Re-runnable: every lookup is remembered. Run after locations.mjs,
//                                     locations-mb.mjs and (optionally) locations-mb-areas.mjs.
// Every place is identified as a Wikidata place record, and city, state and country are all read from that record,
// never from the artist's own country:
//   - Wikidata artists: the record of where the act formed, or the birthplace
//   - MusicBrainz areas (locations-mb-areas.mjs): matched by MusicBrainz area ID
//   - everything else: matched by place name, preferring a well-known place in the artist's country
// Then: boroughs and neighbourhoods fold into their city (Brooklyn -> New York, Hackney -> London), names are the
// English ones (Wien -> Vienna), a birthplace abroad gives way to the artist's own country, and related acts share
// the most specific location ("James Brown & The Famous Flames" takes James Brown's).
import { DatabaseSync } from 'node:sqlite';

const WD = 'https://query.wikidata.org/sparql';
const UA = 'album-metadata-script/1.0';
const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS wd_artist_place (artist_id TEXT PRIMARY KEY, form TEXT, born TEXT, origin TEXT, citizen TEXT);
  CREATE TABLE IF NOT EXISTS mb_wd (mbid TEXT PRIMARY KEY, qid TEXT);
  CREATE TABLE IF NOT EXISTS name_place (city TEXT, hint TEXT, qid TEXT, found INTEGER, PRIMARY KEY (city, hint));
  CREATE TABLE IF NOT EXISTS wd_place (qid TEXT PRIMARY KEY, label TEXT, parent TEXT, city_like INTEGER, iso TEXT, country TEXT, country_label TEXT);`);
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const tx = fn => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };
const tableExists = n => !!db.prepare('SELECT 1 FROM sqlite_master WHERE name = ?').get(n);

async function sparql(query, tries = 4) {
  for (let t = 0; t < tries; t++) {
    try {
      const res = await fetch(WD, { method: 'POST', signal: AbortSignal.timeout(90_000),
        headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/sparql-results+json', 'user-agent': UA },
        body: 'query=' + encodeURIComponent(query) });
      if (res.ok) { await sleep(700); return (await res.json()).results.bindings; }
      await sleep(res.status === 429 ? 20_000 : 4000 * (t + 1));
    } catch { await sleep(4000 * (t + 1)); }
  }
  return null;
}
/** Runs a query over a list in batches; a failing batch is split in two and retried, single failures are skipped. */
async function batched(label, items, size, build, handle) {
  const queue = []; for (let i = 0; i < items.length; i += size) queue.push(items.slice(i, i + size));
  let done = 0, lastLog = 0;
  for (let part; (part = queue.shift());) {
    const rows = await sparql(build(part), part.length > 1 ? 2 : 3);
    if (!rows) {
      if (part.length > 1) { const h = part.length >> 1; queue.unshift(part.slice(0, h), part.slice(h)); } else { handle(part, [], true); done++; }
      continue;
    }
    tx(() => handle(part, rows, false)); done += part.length;
    if (Date.now() - lastLog > 15_000 || done === items.length) { log(`[${label}] ${done}/${items.length}`); lastLog = Date.now(); }
  }
}
const qid = b => { const v = b?.value?.split('/').pop(); return /^Q\d+$/.test(v ?? '') ? v : null; };

// ---------- countries and states ----------
const SHORT = { 'United States': 'USA', 'United States of America': 'USA', 'United Kingdom': 'UK', "People's Republic of China": 'China',
  'Kingdom of the Netherlands': 'Netherlands', 'Czech Republic': 'Czechia', 'Türkiye': 'Turkey', 'Russian Federation': 'Russia', 'Republic of Ireland': 'Ireland',
  'The Bahamas': 'Bahamas', 'Kingdom of Denmark': 'Denmark', 'Danish Realm': 'Denmark', 'State of Palestine': 'Palestine', 'Republic of the Congo': 'Congo' };
const short = c => c == null ? null : SHORT[c] ?? c;
const regionNames = new Intl.DisplayNames(['en'], { type: 'region' });
const COUNTRIES = new Set(['Czechia', 'Turkey', 'Russia', 'South Korea']);
for (let a = 65; a <= 90; a++) for (let b = 65; b <= 90; b++) { const c = String.fromCharCode(a, b); try { const n = regionNames.of(c); if (n && n !== c) COUNTRIES.add(short(n)); } catch {} }
const codeCountry = code => { try { return code && code.length === 2 ? short(regionNames.of(code)) : null; } catch { return null; } };
const pairs = s => Object.fromEntries(s.split('|').map(p => p.split('=')));
const STATES = {
  USA: pairs('Alabama=AL|Alaska=AK|Arizona=AZ|Arkansas=AR|California=CA|Colorado=CO|Connecticut=CT|Delaware=DE|Florida=FL|Georgia=GA|Hawaii=HI|Idaho=ID|Illinois=IL|Indiana=IN|Iowa=IA|Kansas=KS|Kentucky=KY|Louisiana=LA|Maine=ME|Maryland=MD|Massachusetts=MA|Michigan=MI|Minnesota=MN|Mississippi=MS|Missouri=MO|Montana=MT|Nebraska=NE|Nevada=NV|New Hampshire=NH|New Jersey=NJ|New Mexico=NM|New York=NY|North Carolina=NC|North Dakota=ND|Ohio=OH|Oklahoma=OK|Oregon=OR|Pennsylvania=PA|Rhode Island=RI|South Carolina=SC|South Dakota=SD|Tennessee=TN|Texas=TX|Utah=UT|Vermont=VT|Virginia=VA|Washington=WA|West Virginia=WV|Wisconsin=WI|Wyoming=WY|Puerto Rico=PR|District of Columbia=DC'),
  Canada: pairs('Ontario=ON|Quebec=QC|Québec=QC|British Columbia=BC|Alberta=AB|Manitoba=MB|Saskatchewan=SK|Nova Scotia=NS|New Brunswick=NB|Newfoundland and Labrador=NL|Prince Edward Island=PE|Yukon=YT|Northwest Territories=NT|Nunavut=NU'),
  Australia: pairs('New South Wales=NSW|Victoria=VIC|Queensland=QLD|Western Australia=WA|South Australia=SA|Tasmania=TAS|Australian Capital Territory=ACT|Northern Territory=NT'),
  UK: pairs('England=England|Scotland=Scotland|Wales=Wales|Northern Ireland=Northern Ireland'),
};
const GB_ISO = { ENG: 'England', SCT: 'Scotland', WLS: 'Wales', NIR: 'Northern Ireland' };
const ISO_RE = /^(US|CA|AU)-[A-Z]{2,3}$|^GB-(ENG|SCT|WLS|NIR)$/;
const stateOf = iso => { if (!iso || !ISO_RE.test(iso)) return null; const [c, s] = iso.split('-'); return c === 'GB' ? GB_ISO[s] : s; };
const CLASSICAL = new Set(['Classical', 'Opera']);

// ---------- the artists ----------
const credits = db.prepare(`
  WITH c AS (SELECT a.artist, MAX(a.artist_popularity) pop, group_concat(DISTINCT a.genre) genres, MIN(a.album_id) album_id
    FROM albums a WHERE a.removed IS NULL AND a.artist IS NOT NULL AND a.artist <> '' GROUP BY a.artist)
  SELECT c.artist, c.pop, c.genres, l.location raw, x.artist_id, w.location wd, n.name lead
  FROM c LEFT JOIN artist_locations l USING (artist) LEFT JOIN album_artist x USING (album_id)
    LEFT JOIN artist_wd w ON w.artist_id = x.artist_id LEFT JOIN artist_names n ON n.artist_id = x.artist_id
  ORDER BY c.pop DESC`).all();
const mbCached = db.prepare('SELECT location, composer FROM mb_artist WHERE name = ?');
const mbArea = new Map(tableExists('mb_area') ? db.prepare('SELECT * FROM mb_area').all().map(r => [r.name, r]) : []);
for (const c of credits) {
  if (!c.raw) continue;
  const parts = c.raw.split(', ');
  c.hint = parts.length > 1 ? short(parts.pop()) : COUNTRIES.has(short(c.raw)) ? short(c.raw) : null;
  c.rawCity = parts.length && !(parts.length === 1 && c.hint && !c.raw.includes(', ')) ? parts.join(', ') : null;
  // "California, United States" or a bare "California": a state, not a city
  const stateCountry = c.rawCity && Object.keys(STATES).find(k => STATES[k][c.rawCity] && (!c.hint || c.hint === k));
  if (stateCountry && c.rawCity !== 'New York') { c.rawState = STATES[stateCountry][c.rawCity]; c.hint = stateCountry; c.rawCity = null; }
  c.fromWd = c.raw === c.wd;
  // Who the location belongs to: the lead artist, or for classical credits the performer it was taken from.
  const lead = c.lead && c.artist.startsWith(c.lead) ? c.lead : null;
  const all = lead ? [lead, ...c.artist.slice(lead.length).split(', ').map(s => s.trim()).filter(Boolean)] : c.artist.split(', ');
  const classical = (c.genres ?? '').split(',').some(g => CLASSICAL.has(g)) && all.length > 1;
  c.who = classical ? all.find(n => { const r = mbCached.get(n); return r && !r.composer && r.location; }) : all[0];
  c.area = c.rawCity ? null : mbArea.get(c.who) ?? null;
}

// ---------- 1. Wikidata artists: the place records themselves ----------
{
  const have = new Set(db.prepare('SELECT artist_id FROM wd_artist_place').all().map(r => r.artist_id));
  const todo = [...new Set(credits.filter(c => c.fromWd && c.artist_id).map(c => c.artist_id))].filter(id => !have.has(id));
  const put = db.prepare('INSERT OR REPLACE INTO wd_artist_place VALUES (?, ?, ?, ?, ?)');
  if (todo.length) log(`[artists] ${todo.length} Wikidata artists to read`);
  await batched('artists', todo, 150, ids => `SELECT ?sid ?form ?born ?origin ?citizen WHERE {
      VALUES ?sid { ${ids.map(s => `"${s}"`).join(' ')} } ?a wdt:P1902 ?sid.
      OPTIONAL { ?a wdt:P740 ?form } OPTIONAL { ?a wdt:P19 ?born } OPTIONAL { ?a wdt:P495 ?origin } OPTIONAL { ?a wdt:P27 ?citizen } }`,
    (ids, rows, failed) => {
      if (failed) return;
      const got = new Map();
      for (const b of rows) {
        const r = got.get(b.sid.value) ?? { form: null, born: null, origin: null, citizen: new Set() };
        r.form ??= qid(b.form); r.born ??= qid(b.born); r.origin ??= qid(b.origin); if (qid(b.citizen)) r.citizen.add(qid(b.citizen));
        got.set(b.sid.value, r);
      }
      for (const id of ids) { const r = got.get(id); put.run(id, r?.form ?? null, r?.born ?? null, r?.origin ?? null, r ? [...r.citizen].join(',') : null); }
    });
}
const wdArtist = new Map(db.prepare('SELECT * FROM wd_artist_place').all().map(r => [r.artist_id, r]));

// ---------- 2. MusicBrainz areas, by ID ----------
{
  const have = new Set(db.prepare('SELECT mbid FROM mb_wd').all().map(r => r.mbid));
  const ids = new Set();
  for (const a of mbArea.values()) { if (a.begin_id) ids.add(a.begin_id); if (a.area_id) ids.add(a.area_id); }
  const todo = [...ids].filter(id => !have.has(id));
  const put = db.prepare('INSERT OR REPLACE INTO mb_wd VALUES (?, ?)');
  if (todo.length) log(`[areas] ${todo.length} MusicBrainz areas to match`);
  await batched('areas', todo, 150, part => `SELECT ?m ?p WHERE { VALUES ?m { ${part.map(s => `"${s}"`).join(' ')} } ?p wdt:P982 ?m. }`,
    (part, rows, failed) => {
      if (failed) return;
      const got = new Map(rows.map(b => [b.m.value, qid(b.p)]));
      for (const id of part) put.run(id, got.get(id) ?? null);
    });
}
const mbWd = new Map(db.prepare('SELECT * FROM mb_wd').all().map(r => [r.mbid, r.qid]));

// ---------- 3. everything else, by place name ----------
const wantNames = new Map();   // "city|hint" -> [city, hint]
for (const c of credits) {
  if (!c.raw) continue;
  const useWd = c.fromWd && (wdArtist.get(c.artist_id)?.form || wdArtist.get(c.artist_id)?.born);
  if (c.rawCity && !useWd) wantNames.set(c.rawCity + '|' + (c.hint ?? ''), [c.rawCity, c.hint ?? '']);
  // An area MusicBrainz knows but Wikidata could not match by ID is matched by its name instead.
  for (const [id, name] of c.area ? [[c.area.begin_id, c.area.begin_name], [c.area.area_type === 'Country' ? null : c.area.area_id, c.area.area_name]] : [])
    if (id && !mbWd.get(id) && name) { const h = codeCountry(c.area.country) ?? ''; wantNames.set(name + '|' + h, [name, h]); }
}
{
  const have = new Set(db.prepare('SELECT city, hint FROM name_place').all().map(r => r.city + '|' + r.hint));
  const todo = [...wantNames].filter(([k]) => !have.has(k)).map(([, v]) => v);
  const put = db.prepare('INSERT OR REPLACE INTO name_place VALUES (?, ?, ?, ?)');
  if (todo.length) log(`[names] ${todo.length} place names to identify`);
  // Places are settlements (they have a population) or parts of one (borough, neighbourhood, suburb, district).
  await batched('names', todo, 12, part => `SELECT ?name ?c ?countryLabel ?links WHERE {
      VALUES ?name { ${[...new Set(part.map(p => p[0]))].flatMap(n => ['en', 'de', 'fr', 'it', 'es', 'pt'].map(l => JSON.stringify(n) + '@' + l)).join(' ')} }
      ?c rdfs:label ?name; wikibase:sitelinks ?links.
      { ?c wdt:P1082 ?pop } UNION { ?c wdt:P31 ?t. VALUES ?t { wd:Q123705 wd:Q408804 wd:Q211690 wd:Q2755753 wd:Q188509 wd:Q4286337 wd:Q2983893 } }
      OPTIONAL { ?c wdt:P17 ?country }
      SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`,
    (part, rows, failed) => {
      for (const [city, hint] of part) {
        if (failed) { put.run(city, hint, null, -1); continue; }
        const cands = new Map();
        for (const b of rows) {
          if (b.name.value !== city || !qid(b.c)) continue;
          const links = Number(b.links.value), cur = cands.get(qid(b.c));
          if (!cur || links > cur.links) cands.set(qid(b.c), { q: qid(b.c), links, country: short(b.countryLabel?.value) });
        }
        const all = [...cands.values()].sort((a, b) => b.links - a.links);
        const local = hint ? all.filter(x => x.country === hint) : [];
        // A place in the artist's own country wins unless it is obscure next to a famous namesake (Budapest, Georgia).
        const scope = local.length && local[0].links >= Math.max(2, 0.15 * all[0].links) ? local : all;
        const clear = scope.length && (scope.length === 1 || scope[0].links >= 1.3 * scope[1].links);
        put.run(city, hint, clear ? scope[0].q : null, all.length);
      }
    });
}
const namePlace = new Map(db.prepare('SELECT * FROM name_place').all().map(r => [r.city + '|' + r.hint, r]));

// ---------- 4. the place records and the places they sit in ----------
{
  const need = new Set();
  for (const a of wdArtist.values()) for (const q of [a.form, a.born, a.origin, ...(a.citizen ?? '').split(',')]) if (q) need.add(q);
  for (const q of mbWd.values()) if (q) need.add(q);
  for (const r of namePlace.values()) if (r.qid) need.add(r.qid);
  const put = db.prepare('INSERT OR REPLACE INTO wd_place VALUES (?, ?, ?, ?, ?, ?, ?)');
  for (let depth = 0; depth < 9; depth++) {
    const have = new Map(db.prepare('SELECT qid, parent FROM wd_place').all().map(r => [r.qid, r.parent]));
    for (const p of have.values()) if (p) need.add(p);
    const todo = [...need].filter(q => !have.has(q));
    if (!todo.length) break;
    log(`[places] level ${depth + 1}: ${todo.length} place records to read`);
    await batched('places', todo, 80, part => `SELECT ?p ?pLabel ?parent ?iso ?country ?countryLabel ?city ?sub WHERE {
        VALUES ?p { ${part.map(q => 'wd:' + q).join(' ')} }
        OPTIONAL { ?p wdt:P131 ?parent } OPTIONAL { ?p wdt:P300 ?iso } OPTIONAL { ?p wdt:P17 ?country }
        BIND(EXISTS { ?p wdt:P31/wdt:P279* ?t. FILTER(?t IN (wd:Q486972, wd:Q15284)) } AS ?city)
        BIND(EXISTS { ?p wdt:P31/wdt:P279* ?n. FILTER(?n IN (wd:Q408804, wd:Q211690, wd:Q123705, wd:Q2755753, wd:Q188509, wd:Q4286337, wd:Q2983893)) } AS ?sub)
        SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`,
      (part, rows, failed) => {
        const got = new Map();
        for (const b of rows) {
          const q = qid(b.p); if (!q) continue;
          const r = got.get(q) ?? { label: null, parent: null, city: 0, iso: null, country: null, countryLabel: null };
          const label = b.pLabel?.value; if (label && !/^Q\d+$/.test(label)) r.label ??= label;
          r.parent ??= qid(b.parent); if (b.iso && ISO_RE.test(b.iso.value)) r.iso = b.iso.value; else r.iso ??= b.iso?.value ?? null;
          r.country ??= qid(b.country); r.countryLabel ??= b.countryLabel?.value ?? null;
          r.city = b.city?.value === 'true' && b.sub?.value !== 'true' ? 1 : 0;
          got.set(q, r);
        }
        for (const q of part) { const r = got.get(q) ?? {}; put.run(q, r.label ?? null, r.parent === q ? null : r.parent ?? null, r.city ?? 0, r.iso ?? null, r.country ?? null, r.countryLabel ?? null); }
      });
  }
}
const place = new Map(db.prepare('SELECT * FROM wd_place').all().map(r => [r.qid, r]));

// ---------- 5. from a place record to { city, state, country } ----------
const NYC = 'Q60', LONDON = 'Q84', GREATER_LONDON = 'Q23306', DC = 'Q61';
// "Caborca Municipality" -> "Caborca", "London Borough of Hackney" -> "Hackney"
const tidy = s => s.replace(/^[0-9]+\S* arrondissement of /i, '')
  .replace(/ (Municipality|Prefecture|Province|metropolitan area|Metropolitan Region|Metropolitan)$/i, '')
  .replace(/^(City|London Borough|Royal Borough|Metropolitan Borough|District|Regional Municipality|Regional District) of /, '');
function describe(q) {
  const chain = [];
  for (let cur = q, n = 0; cur && n < 12 && !chain.some(x => x.qid === cur); n++) { const r = place.get(cur); if (!r) break; chain.push(r); cur = r.parent; }
  if (!chain.length || !chain[0].label) return null;
  const first = chain[0], ids = new Set(chain.map(x => x.qid));
  const country = short(chain.find(x => x.country_label && !/^Q\d+$/.test(x.country_label))?.country_label ?? (first.qid === first.country ? first.label : null));
  if (first.country === first.qid || (!first.parent && !first.country && COUNTRIES.has(short(first.label)))) return { city: null, state: null, country: short(first.label) };
  const state = stateOf(chain.find(x => stateOf(x.iso))?.iso);
  if (ids.has(DC)) return { city: 'Washington', state: 'DC', country: 'USA' };
  if (ids.has(NYC)) return { city: 'New York', state: 'NY', country: 'USA' };
  if (ids.has(LONDON) || ids.has(GREATER_LONDON)) return { city: 'London', state: 'England', country: 'UK' };
  if (stateOf(first.iso)) return { city: null, state, country };                 // the place is itself a state
  // The nearest town or city going upward; a neighbourhood or district with none above it keeps its own name.
  // Going upward until the first state, province or country: the outermost town or city on the way is the one
  // shown, so a neighbourhood, a hospital or a village inside a city all fold into that city.
  const stop = chain.findIndex(x => x.iso || x.qid === x.country);
  const below = (stop < 0 ? chain : chain.slice(0, stop)).filter(x => x.label);
  const REGION = /(County|District|Division|Region|Province|Prefecture|Oblast|Tehsil|Governorate|Department|Canton|Voivodeship|Parish)$/i;
  const town = below.filter(x => x.city_like && !REGION.test(x.label)).pop() ?? below.find(x => !REGION.test(x.label)) ?? first;
  return { city: tidy(town.label), state, country };
}

// ---------- 6. one location per artist ----------
const count = { wikidata: 0, area: 0, name: 0, abroad: 0, raw: 0 };
/** A birthplace in another country gives way to the artist's own country. */
const home = (loc, own) => { if (loc && own && loc.country && loc.country !== own && COUNTRIES.has(own)) { count.abroad++; return { city: null, state: null, country: own }; } return loc; };
for (const c of credits) {
  if (!c.raw) continue;
  let loc = null;
  const w = c.fromWd ? wdArtist.get(c.artist_id) : null;
  if (w && (w.form || w.born)) {
    loc = describe(w.form ?? w.born);
    // Wikidata's citizenship statements proved unreliable, so the birthplace stands - unless MusicBrainz, which
    // was asked about this artist, places them in a different country (born abroad). Then MusicBrainz decides below.
    const mbCountry = c.area ? codeCountry(c.area.country) : null;
    if (loc && !w.form && mbCountry && loc.country && loc.country !== mbCountry) { loc = null; count.abroad++; }
    if (loc) count.wikidata++;
  }
  // Country only so far: a MusicBrainz area may name the city.
  if ((!loc || !loc.city) && c.area) {
    const own = codeCountry(c.area.country) ?? loc?.country ?? c.hint;
    for (const [id, name] of [[c.area.begin_id, c.area.begin_name], [c.area.area_type === 'Country' ? null : c.area.area_id, c.area.area_name]]) {
      if (!id) continue;
      const q = mbWd.get(id) ?? namePlace.get(name + '|' + (codeCountry(c.area.country) ?? ''))?.qid;
      const d = q ? describe(q) : null;
      if (d && (d.city || d.state) && (!own || d.country === own)) { loc = d; count.area++; break; }
    }
    if (!loc && own) loc = { city: null, state: null, country: own };
  }
  if (!loc && c.rawCity) {
    const r = namePlace.get(c.rawCity + '|' + (c.hint ?? ''));
    const d = r?.qid ? describe(r.qid) : null;
    if (d) { loc = home(d, c.hint); count.name++; }
    // No such place anywhere: drop the city. Ambiguous (several Springfields): keep the name, without a state.
    else { loc = { city: r && r.found === 0 ? null : c.rawCity, state: null, country: c.hint }; count.raw++; }
  }
  if (!loc) { loc = { city: null, state: c.rawState ?? null, country: c.hint ?? (c.rawCity ? null : short(c.raw)) }; count.raw++; }
  if (loc.city || loc.state || loc.country) c.loc = loc;
}
log(`[resolve] from Wikidata records ${count.wikidata}, MusicBrainz areas ${count.area}, place names ${count.name}, left as they were ${count.raw}; ${count.abroad} born abroad shown by country`);

// ---------- 7. related artists share the most specific location ----------
const level = p => !p ? 0 : p.city ? 3 : p.state ? 2 : 1;
const norm = s => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim().replace(/^the /, '');
const SPLIT = /\s*(?:&|\+|\/|\band\b|\bwith\b|\bfeat\.?|\bfeaturing\b|\bvs\.?|\by\b|\bx\b)\s*/i;
const index = new Map();
for (const c of credits) { const k = norm(c.artist); if (k && !index.has(k)) index.set(k, c); }
const related = [];   // [the longer credit, the artist named in it, whether the location may also flow back up]
for (const c of credits) {
  // Names in a comma list count as they are. Inside one ("X & The Ys") only names of two or more words count.
  const list = c.artist.split(/\s*,\s*/).filter(Boolean), pieces = [];
  list.forEach(part => {
    pieces.push([norm(part), false]);
    const sub = part.split(SPLIT).map(norm).filter(Boolean);
    if (sub.length > 1) sub.forEach((s, j) => { if (s.split(' ').length >= 2) pieces.push([s, list.length === 1 && j === 0]); });
  });
  if (pieces.length > 1) { for (const [s, up] of pieces) { const o = index.get(s); if (o && o !== c) related.push([c, o, up]); } }
  else {
    // "The Jimi Hendrix Experience" / "Dave Matthews Band": a full name of two or more words inside a longer name.
    const words = norm(c.artist).split(' ');
    for (let n = words.length - 1; n >= 2; n--) for (let i = 0; i + n <= words.length; i++) {
      const s = words.slice(i, i + n).join(' '), o = s.length >= 8 ? index.get(s) : null;
      if (o && o !== c) related.push([c, o, true]);
    }
  }
}
const composers = new Set(db.prepare('SELECT name FROM mb_artist WHERE composer = 1').all().map(r => norm(r.name)));
const agree = (a, b) => !a || !b || (a.country === b.country && (!a.state || !b.state || a.state === b.state));
let inherited = 0;
const take = (to, from) => {
  if (!from.loc || !agree(to.loc, from.loc) || composers.has(norm(from.artist))) return;
  if (level(from.loc) > level(to.loc)) { to.loc = { ...from.loc }; to.from = from.from ?? from.artist; inherited++; }
};
for (const [c, o, up] of related) if (up) take(o, c);
for (const [c, o] of related) take(c, o);

// ---------- write ----------
db.exec(`DROP TABLE IF EXISTS artist_display; CREATE TABLE artist_display (artist TEXT PRIMARY KEY, location TEXT, inherited_from TEXT);`);
const put = db.prepare('INSERT OR REPLACE INTO artist_display VALUES (?, ?, ?)');
const tally = { city: 0, state: 0, country: 0 };
tx(() => {
  for (const c of credits) {
    if (!c.loc) continue;
    put.run(c.artist, [c.loc.city, c.loc.state, c.loc.country].filter(Boolean).join(', '), c.from ?? null);
    tally[c.loc.city ? 'city' : c.loc.state ? 'state' : 'country']++;
  }
});
log(`[done] ${credits.length} artists: ${tally.city} with a city, ${tally.state} state only, ${tally.country} country only, ${credits.length - tally.city - tally.state - tally.country} none; ${inherited} inherited`);
db.close();
