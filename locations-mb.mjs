// Fills in the artist locations Wikidata did not have, using MusicBrainz (name search, 1 request per second).
//   node locations-mb.mjs [--limit n]
// Run locations.mjs first. Safe to stop and re-run: every name looked up is remembered.
//
// Rules per artist credit (the artist string on an album, e.g. "Drake, 21 Savage"):
//   - normal credits: the lead artist's Wikidata location, else MusicBrainz for the lead, else for the other names in order
//   - classical / opera credits with several names: composers are skipped and the first performer
//     (orchestra, ensemble, soloist, conductor) with a known location is used; the composer is only a last resort
import { DatabaseSync } from 'node:sqlite';
import { readFileSync, writeFileSync } from 'node:fs';

const API = 'https://metadata.aun.rest';
const MB = 'https://musicbrainz.org/ws/2/artist';
const UA = 'album-metadata-script/1.0';
const CLASSICAL = new Set(['Classical', 'Opera']);
const LIMIT = (() => { const i = process.argv.indexOf('--limit'); return i > 0 ? Number(process.argv[i + 1]) : Infinity; })();

const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS artist_names (artist_id TEXT PRIMARY KEY, name TEXT);
  CREATE TABLE IF NOT EXISTS mb_artist (name TEXT PRIMARY KEY, location TEXT, composer INTEGER, type TEXT);
  CREATE TABLE IF NOT EXISTS artist_locations (artist TEXT PRIMARY KEY, location TEXT);`);
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const tx = fn => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };

// Progress for the browser's status bar; left alone while another job (the track fetch) is reporting.
const started = Date.now(); let lastStatus = 0;
function status(step, done, total, state = 'running') {
  if (state === 'running' && Date.now() - lastStatus < 2000) return;
  lastStatus = Date.now();
  try {
    const cur = JSON.parse(readFileSync('status.json', 'utf8'));
    if (cur.pid !== process.pid && cur.state === 'running' && Date.now() - cur.updated < 120_000) return;
  } catch {}
  try { writeFileSync('status.json', JSON.stringify({ pid: process.pid, job: 'Artist locations', step, done, total, state, started, updated: Date.now() })); } catch {}
}

// ---------- lead artist names ----------
async function leadNames() {
  const todo = db.prepare(`SELECT DISTINCT x.artist_id FROM album_artist x LEFT JOIN artist_names n USING (artist_id)
    WHERE x.artist_id IS NOT NULL AND n.artist_id IS NULL`).all().map(r => r.artist_id);
  if (!todo.length) return;
  log(`[names] ${todo.length} lead artists need their name`);
  const put = db.prepare('INSERT OR REPLACE INTO artist_names VALUES (?, ?)');
  for (let i = 0; i < todo.length; i += 400) {
    const ids = todo.slice(i, i + 400);
    let json = null;
    for (let t = 0; t < 5 && !json; t++) {
      try {
        const res = await fetch(API + '/batch/lookup', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ artists: ids }), signal: AbortSignal.timeout(120_000) });
        if (res.ok) json = await res.json(); else await sleep(3000);
      } catch { await sleep(3000); }
    }
    const found = json?.artists ?? {};
    tx(() => { for (const id of ids) if (found[id]?.name) put.run(id, found[id].name); });
    log(`[names] ${Math.min(i + 400, todo.length)}/${todo.length}`);
    status('Reading artist names', Math.min(i + 400, todo.length), todo.length);
  }
}

// ---------- MusicBrainz ----------
const norm = s => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/&/g, 'and').replace(/[^a-z0-9]+/g, '');
const countryName = new Intl.DisplayNames(['en'], { type: 'region' });
const getMb = db.prepare('SELECT location, composer, type FROM mb_artist WHERE name = ?');
const putMb = db.prepare('INSERT OR REPLACE INTO mb_artist VALUES (?, ?, ?, ?)');
let requests = 0, lastCall = 0;

function locationOf(a) {
  let country = null;
  try { if (a.country && a.country.length === 2) country = countryName.of(a.country); } catch {}
  const area = a.area, begin = a['begin-area'];
  if (!country && area?.type === 'Country') country = area.name;
  const city = begin?.name && begin.type !== 'Country' ? begin.name : area && area.type !== 'Country' ? area.name : null;
  if (!country && begin?.type === 'Country') country = begin.name;
  return city && country && city !== country ? `${city}, ${country}` : city || country || null;
}

/** Looks one name up (cached). Returns { location, composer, type }; location is null when nothing usable was found. */
async function mb(name) {
  const hit = getMb.get(name);
  if (hit) return hit;
  const phrase = name.replace(/[\\"]/g, ' ');
  const url = `${MB}?fmt=json&limit=5&query=` + encodeURIComponent(`artist:"${phrase}" OR alias:"${phrase}"`);
  let list = null;
  for (let t = 0; t < 6 && !list; t++) {
    const wait = 1250 -(Date.now() - lastCall); if (wait > 0) await sleep(wait);
    lastCall = Date.now(); requests++;
    try {
      const res = await fetch(url, { headers: { 'user-agent': UA, accept: 'application/json' }, signal: AbortSignal.timeout(30_000) });
      if (res.ok) list = (await res.json()).artists ?? [];
      else await sleep(res.status === 503 || res.status === 429 ? 2000 * (t + 1) : 2000);
    } catch { await sleep(3000); }
  }
  if (!list) return { location: null, composer: 0, type: null };   // not stored: retried on the next run
  const want = norm(name);
  const same = a => norm(a.name) === want || (a.aliases ?? []).some(x => norm(x.name ?? '') === want);
  // Among same-named artists, one with a location beats one without.
  const matches = list.filter(a => a.score >= 80 && same(a));
  // A top hit with a near-perfect score but a differently written name (e.g. in another script) is still taken.
  const pick = matches.find(a => locationOf(a)) ?? matches[0] ?? (list[0]?.score >= 95 ? list[0] : undefined);
  const out = { location: null, composer: 0, type: null };
  if (pick) {
    out.location = locationOf(pick); out.type = pick.type ?? null;
    const ended = Number(String(pick['life-span']?.end ?? '').slice(0, 4)) || null;
    const words = ((pick.disambiguation ?? '') + ' ' + (pick.tags ?? []).map(t => t.name).join(' ')).toLowerCase();
    // A composer for our purposes: a person who died before the recording era got going, or one described as a composer.
    out.composer = pick.type === 'Person' && ((ended && ended < 1960) || /\bcompos/.test(words)) ? 1 : 0;
  }
  putMb.run(name, out.location, out.composer, out.type);
  return out;
}

// ---------- resolve every artist credit ----------
await leadNames();
const credits = db.prepare(`
  WITH c AS (SELECT a.artist, MAX(a.artist_popularity) pop, group_concat(DISTINCT a.genre) genres, MIN(a.album_id) album_id
    FROM albums a WHERE a.removed IS NULL AND a.artist IS NOT NULL AND a.artist <> '' GROUP BY a.artist)
  SELECT c.artist, c.pop, c.genres, n.name lead, w.location wd
  FROM c LEFT JOIN album_artist x USING (album_id) LEFT JOIN artist_names n ON n.artist_id = x.artist_id
    LEFT JOIN artist_wd w ON w.artist_id = x.artist_id
  ORDER BY c.pop DESC`).all();
log(`[locations] ${credits.length} artist credits; ${credits.filter(c => c.wd).length} have a Wikidata location for the lead artist`);

/** The names in a credit: the lead artist (exact name from the API, which may itself contain commas), then the rest. */
function namesOf(c) {
  const lead = c.lead && c.artist.startsWith(c.lead) ? c.lead : null;
  const rest = (lead ? c.artist.slice(lead.length) : c.artist).split(', ').map(s => s.trim()).filter(Boolean);
  return lead ? [lead, ...rest] : rest;
}

const put = db.prepare('INSERT OR REPLACE INTO artist_locations VALUES (?, ?)');
let done = 0, found = 0, viaMb = 0, performer = 0;
for (const c of credits) {
  if (requests >= LIMIT) break;
  const names = namesOf(c);
  const classical = (c.genres ?? '').split(',').some(g => CLASSICAL.has(g));
  let loc = null;
  if (classical && names.length > 1) {
    let fallback = c.wd;
    for (const n of names) {
      const r = await mb(n);
      if (r.location && !r.composer) { loc = r.location; performer++; break; }
      fallback ??= r.location;
    }
    loc ??= fallback;
  } else {
    loc = c.wd;
    for (const n of names) { if (loc) break; loc = (await mb(n)).location; if (loc) viaMb++; }
  }
  if (loc) { put.run(c.artist, loc); found++; }
  if (++done % 250 === 0) log(`[locations] ${done}/${credits.length} credits, ${found} located (${viaMb} via MusicBrainz, ${performer} classical performers), ${requests} lookups`);
  status('Looking up artist locations', done, credits.length);
}
log(`[done] ${found} of ${done} artist credits have a location (${viaMb} via MusicBrainz, ${performer} classical performers, ${requests} lookups this run)`);
status('Finished', done, credits.length, 'done');
db.close();
