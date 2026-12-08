// Fills in where each artist is from, using Wikidata.
//   node locations.mjs
// 1. finds the Spotify artist ID of every kept album's lead artist (metadata API, 400 albums per request)
// 2. asks Wikidata for those artists' place of formation / birth (200 artists per query)
// 3. stores the result per artist credit in artist_locations, which albums.mjs reads when it rebuilds its outputs
// Safe to re-run: finished albums and artists are skipped.
import { DatabaseSync } from 'node:sqlite';

const API = 'https://metadata.aun.rest';
const WD = 'https://query.wikidata.org/sparql';
const UA = 'album-metadata-script/1.0';
const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS album_artist (album_id TEXT PRIMARY KEY, artist_id TEXT);
  CREATE TABLE IF NOT EXISTS artist_wd (artist_id TEXT PRIMARY KEY, location TEXT);
  CREATE TABLE IF NOT EXISTS artist_locations (artist TEXT PRIMARY KEY, location TEXT);`);
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const tx = fn => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };

async function request(url, init, tries = 5) {
  for (let i = 0; ; i++) {
    try {
      const res = await fetch(url, { ...init, signal: AbortSignal.timeout(120_000) });
      if (res.ok) return await res.json();
      if (i >= tries) throw new Error('HTTP ' + res.status);
      await sleep(res.status === 429 ? 20_000 : 3000 * (i + 1));
    } catch (e) {
      if (i >= tries) throw e;
      await sleep(3000 * (i + 1));
    }
  }
}

async function artistIds() {
  const todo = db.prepare(`SELECT a.album_id FROM albums a LEFT JOIN album_artist x USING (album_id)
    WHERE a.removed IS NULL AND x.album_id IS NULL`).all().map(r => r.album_id);
  if (!todo.length) return;
  log(`[ids] ${todo.length} albums need their artist ID`);
  const put = db.prepare('INSERT OR REPLACE INTO album_artist VALUES (?, ?)');
  const batches = []; for (let i = 0; i < todo.length; i += 400) batches.push(todo.slice(i, i + 400));
  let done = 0;
  const worker = async () => {
    for (let b; (b = batches.shift());) {
      const json = await request(API + '/batch/lookup', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ albums: b }) });
      const found = json.albums ?? {};
      tx(() => { for (const id of b) put.run(id, found[id]?.artists?.[0]?.id ?? null); });
      done += b.length; log(`[ids] ${done}/${todo.length} albums`);
    }
  };
  await Promise.all([worker(), worker()]);
}

const val = (b, k) => b[k]?.value;
// A label Wikidata could not translate comes back as its item number (Q12345): not a usable place name.
const name = v => v && !/^Q\d+$/.test(v) ? v : null;
const place = (city, country) => { city = name(city); country = name(country); return city && country && city !== country ? `${city}, ${country}` : city || country; };

async function wikidata() {
  const todo = db.prepare(`SELECT DISTINCT x.artist_id FROM album_artist x LEFT JOIN artist_wd w USING (artist_id)
    WHERE x.artist_id IS NOT NULL AND w.artist_id IS NULL`).all().map(r => r.artist_id);
  if (!todo.length) return;
  log(`[wikidata] ${todo.length} artists to look up`);
  const put = db.prepare('INSERT OR REPLACE INTO artist_wd VALUES (?, ?)');
  let done = 0, hits = 0;
  for (let i = 0; i < todo.length; i += 200) {
    const ids = todo.slice(i, i + 200);
    const query = `SELECT ?sid ?formLabel ?formCLabel ?bornLabel ?bornCLabel ?ctryLabel ?citLabel WHERE {
      VALUES ?sid { ${ids.map(s => `"${s}"`).join(' ')} } ?a wdt:P1902 ?sid.
      OPTIONAL { ?a wdt:P740 ?form. OPTIONAL { ?form wdt:P17 ?formC } }
      OPTIONAL { ?a wdt:P19 ?born. OPTIONAL { ?born wdt:P17 ?bornC } }
      OPTIONAL { ?a wdt:P495 ?ctry } OPTIONAL { ?a wdt:P27 ?cit }
      SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`;
    const json = await request(WD, { method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/sparql-results+json', 'user-agent': UA },
      body: 'query=' + encodeURIComponent(query) });
    // Best available per artist: where the act formed, else birthplace, else country of origin, else citizenship.
    const best = new Map();
    for (const b of json.results.bindings) {
      const options = [place(val(b, 'formLabel'), val(b, 'formCLabel')), place(val(b, 'bornLabel'), val(b, 'bornCLabel')), name(val(b, 'ctryLabel')), name(val(b, 'citLabel'))];
      const rank = options.findIndex(Boolean);
      if (rank < 0) continue;
      const sid = val(b, 'sid'), cur = best.get(sid);
      if (!cur || rank < cur.rank) best.set(sid, { rank, loc: options[rank] });
    }
    tx(() => { for (const id of ids) put.run(id, best.get(id)?.loc ?? null); });
    done += ids.length; hits += best.size;
    log(`[wikidata] ${done}/${todo.length} artists, ${hits} with a location`);
    await sleep(1000);
  }
}

await artistIds();
await wikidata();
// One location per artist credit as it appears on albums (collaborations take the lead artist's).
db.exec(`DELETE FROM artist_locations;
  INSERT OR IGNORE INTO artist_locations
  SELECT a.artist, w.location FROM albums a JOIN album_artist x USING (album_id) JOIN artist_wd w USING (artist_id)
  WHERE a.removed IS NULL AND w.location IS NOT NULL AND a.artist IS NOT NULL
  GROUP BY a.artist`);
const n = db.prepare('SELECT COUNT(*) n FROM artist_locations').get().n;
const total = db.prepare('SELECT COUNT(DISTINCT artist) n FROM albums WHERE removed IS NULL').get().n;
log(`[done] ${n} of ${total} artist rows have a location. Run "node albums.mjs" to rebuild the browser and artists.csv`);
db.close();
