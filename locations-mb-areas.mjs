// Second MusicBrainz pass: for artists whose location is only a country, a state, or a lone place name,
// fetch the exact MusicBrainz areas (where they began, and where they are based) with their IDs.
// locations-resolve.mjs turns those IDs into a proper "City, ST, Country".
//   node locations-mb-areas.mjs        1 request per second; safe to stop and re-run.
import { DatabaseSync } from 'node:sqlite';
import { readFileSync, writeFileSync } from 'node:fs';

const MB = 'https://musicbrainz.org/ws/2/artist';
const UA = 'album-metadata-script/1.0';
const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS mb_area (name TEXT PRIMARY KEY, begin_id TEXT, begin_name TEXT, begin_type TEXT,
    area_id TEXT, area_name TEXT, area_type TEXT, country TEXT, artist_type TEXT);`);
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));

const started = Date.now(); let lastStatus = 0;
function status(done, total, state = 'running') {
  if (state === 'running' && Date.now() - lastStatus < 2000) return;
  lastStatus = Date.now();
  try { const cur = JSON.parse(readFileSync('status.json', 'utf8')); if (cur.pid !== process.pid && cur.state === 'running' && Date.now() - cur.updated < 120_000) return; } catch {}
  try { writeFileSync('status.json', JSON.stringify({ pid: process.pid, job: 'Artist locations', step: 'Finding cities for country-only artists', done, total, state, started, updated: Date.now() })); } catch {}
}

const CLASSICAL = new Set(['Classical', 'Opera']);
const regionNames = new Intl.DisplayNames(['en'], { type: 'region' });
const COUNTRIES = new Set(['Czechia', 'Türkiye', 'Turkey', 'Russia', 'South Korea', 'Scotland', 'England', 'Wales', 'Northern Ireland']);
for (let a = 65; a <= 90; a++) for (let b = 65; b <= 90; b++) { const c = String.fromCharCode(a, b); try { const n = regionNames.of(c); if (n && n !== c) COUNTRIES.add(n); } catch {} }
const STATES = new Set('Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New Hampshire|New Jersey|New Mexico|North Carolina|North Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|Rhode Island|South Carolina|South Dakota|Tennessee|Texas|Utah|Vermont|Virginia|Washington|West Virginia|Wisconsin|Wyoming|Ontario|Quebec|Québec|British Columbia|Alberta|Manitoba|Saskatchewan|Nova Scotia|New Brunswick|New South Wales|Victoria|Queensland|Western Australia|South Australia|Tasmania'.split('|'));

// Credits whose raw location has no city: just a country, or a state (with or without its country), or one bare name.
const credits = db.prepare(`
  WITH c AS (SELECT a.artist, MAX(a.artist_popularity) pop, group_concat(DISTINCT a.genre) genres, MIN(a.album_id) album_id
    FROM albums a WHERE a.removed IS NULL AND a.artist <> '' GROUP BY a.artist)
  SELECT c.artist, c.genres, l.location raw, n.name lead
  FROM c JOIN artist_locations l USING (artist) LEFT JOIN album_artist x USING (album_id) LEFT JOIN artist_names n ON n.artist_id = x.artist_id
  ORDER BY c.pop DESC`).all();
const vague = raw => { const p = raw.split(', '); return p.length === 1 || (p.length === 2 && STATES.has(p[0])); };
const cached = db.prepare('SELECT location, composer FROM mb_artist WHERE name = ?');
const names = [];
for (const c of credits) {
  if (!vague(c.raw)) continue;
  const lead = c.lead && c.artist.startsWith(c.lead) ? c.lead : null;
  const all = lead ? [lead, ...c.artist.slice(lead.length).split(', ').map(s => s.trim()).filter(Boolean)] : c.artist.split(', ');
  const classical = (c.genres ?? '').split(',').some(g => CLASSICAL.has(g)) && all.length > 1;
  // Classical credits were located through a performer: ask about that performer again, not the composer.
  const who = classical ? all.find(n => { const r = cached.get(n); return r && !r.composer && r.location; }) : all[0];
  if (who) names.push(who);
}
const have = new Set(db.prepare('SELECT name FROM mb_area').all().map(r => r.name));
const todo = [...new Set(names)].filter(n => !have.has(n));
log(`${todo.length} artists to look up (${have.size} already done)`);

const norm = s => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/&/g, 'and').replace(/[^a-z0-9]+/g, '');
const put = db.prepare('INSERT OR REPLACE INTO mb_area VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)');
let done = 0, withCity = 0, last = 0;
for (const name of todo) {
  const phrase = name.replace(/[\\"]/g, ' ');
  const url = `${MB}?fmt=json&limit=5&query=` + encodeURIComponent(`artist:"${phrase}" OR alias:"${phrase}"`);
  let list = null;
  for (let t = 0; t < 6 && !list; t++) {
    const wait = 1250 - (Date.now() - last); if (wait > 0) await sleep(wait);
    last = Date.now();
    try {
      const res = await fetch(url, { headers: { 'user-agent': UA, accept: 'application/json' }, signal: AbortSignal.timeout(30_000) });
      if (res.ok) list = (await res.json()).artists ?? []; else await sleep(res.status === 503 || res.status === 429 ? 2000 * (t + 1) : 2000);
    } catch { await sleep(3000); }
  }
  done++;
  if (!list) continue;   // not stored: retried on the next run
  const want = norm(name);
  const same = a => norm(a.name) === want || (a.aliases ?? []).some(x => norm(x.name ?? '') === want);
  const specific = a => a['begin-area'] || (a.area && a.area.type !== 'Country');
  const matches = list.filter(a => a.score >= 80 && same(a));
  const pick = matches.find(specific) ?? matches[0] ?? (list[0]?.score >= 95 ? list[0] : undefined);
  const b = pick?.['begin-area'], ar = pick?.area;
  put.run(name, b?.id ?? null, b?.name ?? null, b?.type ?? null, ar?.id ?? null, ar?.name ?? null, ar?.type ?? null, pick?.country ?? null, pick?.type ?? null);
  if (pick && specific(pick)) withCity++;
  if (done % 100 === 0) log(`${done}/${todo.length} looked up, ${withCity} with a place more specific than a country`);
  status(done, todo.length);
}
log(`[done] ${done} looked up, ${withCity} with a place more specific than a country`);
status(done, todo.length, 'done');
db.close();
