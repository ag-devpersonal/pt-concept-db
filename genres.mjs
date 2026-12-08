// Looks up a genre for every artist who has none on any album, from public music databases:
//   1. Wikidata     (the artist's "genre" statements, matched by Spotify artist ID, in batches)
//   2. MusicBrainz  (community genre tags, matched by name, 1 request per second)
//   3. Deezer       (the genre of the artist's albums there, matched by name)
// The answer is folded into the genre names the database already uses (same rules as albums.mjs) and stored
// per artist in artist_genre; "node albums.mjs" then gives it to all of that artist's albums and songs.
//   node genres.mjs          Run "node albums.mjs --no-serve" first so album genres are current. Re-runnable.
import { DatabaseSync } from 'node:sqlite';
import { readFileSync } from 'node:fs';

const UA = 'album-metadata-script/1.0';
const db = new DatabaseSync('albums.db');
db.exec(`PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS artist_genre (artist TEXT PRIMARY KEY, genre TEXT, raw TEXT, source TEXT);`);
const log = m => console.log(new Date().toTimeString().slice(0, 8) + ' ' + m);
const sleep = ms => new Promise(r => setTimeout(r, ms));

// The genre-folding rules live in albums.mjs; they are read from there so both scripts always agree.
const src = readFileSync('albums.mjs', 'utf8');
const mainGenre = new Function(src.slice(src.indexOf('const GENRE_WORDS'), src.indexOf('function loadSongs')) + '; return mainGenre;')();
const fold = list => mainGenre(list.join(',') + ',') || null;

async function getJson(url, init = {}, tries = 4) {
  for (let t = 0; t < tries; t++) {
    try {
      const res = await fetch(url, { ...init, headers: { 'user-agent': UA, accept: 'application/json', ...init.headers }, signal: AbortSignal.timeout(60_000) });
      if (res.ok) return await res.json();
      await sleep(res.status === 429 || res.status === 503 ? 3000 * (t + 1) : 2000);
    } catch { await sleep(3000); }
  }
  return null;
}

// Artists (as credited on albums) with no genre on any kept album, and not already looked up.
const todo = db.prepare(`
  WITH c AS (SELECT a.artist, MAX(a.artist_popularity) pop, MIN(a.album_id) album_id
    FROM albums a WHERE a.removed IS NULL AND a.artist <> '' GROUP BY a.artist HAVING COALESCE(SUM(a.genre <> ''), 0) = 0)
  SELECT c.artist, x.artist_id, n.name lead FROM c LEFT JOIN album_artist x USING (album_id)
    LEFT JOIN artist_names n ON n.artist_id = x.artist_id
  WHERE c.artist NOT IN (SELECT artist FROM artist_genre) ORDER BY c.pop DESC`).all();
log(`${todo.length} artists have no genre and have not been looked up yet`);
const put = db.prepare('INSERT OR REPLACE INTO artist_genre VALUES (?, ?, ?, ?)');
const save = (c, list, source) => {
  const genre = fold(list);
  if (!genre) return false;
  put.run(c.artist, genre, list.slice(0, 8).join(', '), source); c.done = true; return true;
};
const count = { Wikidata: 0, MusicBrainz: 0, Deezer: 0 };

// ---------- 1. Wikidata ----------
const withId = todo.filter(c => c.artist_id);
for (let i = 0; i < withId.length; i += 200) {
  const part = withId.slice(i, i + 200);
  const query = `SELECT ?sid ?gLabel WHERE { VALUES ?sid { ${[...new Set(part.map(c => c.artist_id))].map(s => `"${s}"`).join(' ')} }
    ?a wdt:P1902 ?sid; wdt:P136 ?g. SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`;
  const json = await getJson('https://query.wikidata.org/sparql', { method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/sparql-results+json' }, body: 'query=' + encodeURIComponent(query) });
  const by = new Map();
  for (const b of json?.results.bindings ?? []) { const l = by.get(b.sid.value) ?? []; if (!/^Q\d+$/.test(b.gLabel.value)) l.push(b.gLabel.value.toLowerCase()); by.set(b.sid.value, l); }
  for (const c of part) if (by.get(c.artist_id)?.length && save(c, by.get(c.artist_id), 'Wikidata')) count.Wikidata++;
  await sleep(800);
}
log(`Wikidata: ${count.Wikidata} artists`);

// ---------- 2. MusicBrainz, then 3. Deezer ----------
const norm = s => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/&/g, 'and').replace(/[^a-z0-9]+/g, '');
const nameOf = c => c.lead && c.artist.startsWith(c.lead) ? c.lead : c.artist.split(', ')[0];
let deezerGenres = null, n = 0;
const rest = todo.filter(c => !c.done);
for (const c of rest) {
  const name = nameOf(c), want = norm(name);
  // MusicBrainz: tags of the best same-named artist
  const phrase = name.replace(/[\\"]/g, ' ');
  const mb = await getJson('https://musicbrainz.org/ws/2/artist?fmt=json&limit=5&query=' + encodeURIComponent(`artist:"${phrase}" OR alias:"${phrase}"`));
  await sleep(1150);
  const hit = (mb?.artists ?? []).filter(a => a.score >= 80 && norm(a.name) === want).find(a => a.tags?.length);
  if (hit) {
    const tags = hit.tags.sort((a, b) => b.count - a.count).map(t => t.name.toLowerCase());
    if (save(c, tags, 'MusicBrainz')) count.MusicBrainz++;
  }
  if (!c.done) {
    // Deezer: the genres of the same-named artist's albums
    const found = await getJson('https://api.deezer.com/search/artist?limit=5&q=' + encodeURIComponent(name));
    const artist = (found?.data ?? []).find(a => norm(a.name) === want);
    if (artist) {
      const albums = await getJson(`https://api.deezer.com/artist/${artist.id}/albums?limit=25`);
      deezerGenres ??= new Map(((await getJson('https://api.deezer.com/genre'))?.data ?? []).map(g => [g.id, g.name.toLowerCase()]));
      const names = (albums?.data ?? []).map(a => deezerGenres.get(a.genre_id)).filter(g => g && g !== 'all');
      if (names.length && save(c, names, 'Deezer')) count.Deezer++;
    }
    await sleep(250);
  }
  if (!c.done) put.run(c.artist, null, null, null);   // looked up, nothing usable: not asked again
  if (++n % 50 === 0) log(`${n}/${rest.length} looked up by name (MusicBrainz ${count.MusicBrainz}, Deezer ${count.Deezer})`);
}
const total = db.prepare('SELECT COUNT(*) n, SUM(genre IS NOT NULL) found FROM artist_genre').get();
log(`[done] this run: Wikidata ${count.Wikidata}, MusicBrainz ${count.MusicBrainz}, Deezer ${count.Deezer}. Overall ${total.found} of ${total.n} looked-up artists have a genre. Run "node albums.mjs" to apply.`);
db.close();
