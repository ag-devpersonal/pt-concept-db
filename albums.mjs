#!/usr/bin/env node
// Turns a CSV of Spotify songs into a CSV of the unique albums they belong to, with album art.
//
//   node albums.mjs SpotifyFeatures.csv     build everything from a CSV of songs
//   node albums.mjs                        rebuild albums.csv and albums.html from the saved database
//
// Steps (each one resumes where it left off if you stop and re-run):
//   1. read the song IDs and genres from the CSV
//   2. look the songs up 400 at a time on metadata.aun.rest and record each one's album
//   3. apply the cleanup rules (various-artists albums, singles, duplicate editions)
//   4. write albums.csv
//
//   5. write albums.html, a browser for the result (open it by double-clicking)
//
// Options: --albums <n>     stop at n unique albums, sampled evenly across the whole CSV (for a trial)
//          --limit <n>      only use the first n songs of the CSV
//          --serve          open the browser at http://localhost:4173; a cover is saved into art/ the
//                           first time its album is viewed
//          --tracks         fetch the full track list of every album (fills the song database, songs.csv)
//          --art            download every cover up front instead (slow)
//          --cleanup        with no CSV: run just the cleanup rules
//          --no-cleanup     keep various-artists albums, singles and duplicate editions
//          --art-size <px>  640 (default, the first image), 300 or 64
//          --db <file>  --out <csv>  --art-dir <dir>
// No dependencies: needs Node 22.5+.

import { DatabaseSync } from 'node:sqlite';
import { readFileSync, writeFileSync, mkdirSync, existsSync, renameSync, readdirSync, statSync, openSync, writeSync, closeSync } from 'node:fs';
import { join } from 'node:path';
import { createServer } from 'node:http';

const API = 'https://metadata.aun.rest';
const BATCH_SIZE = 400, BATCH_CONCURRENCY = 3, ART_CONCURRENCY = 8;

const argv = process.argv.slice(2);
const flag = name => argv.includes(`--${name}`);
const opt = (name, fallback) => { const i = argv.indexOf(`--${name}`); return i >= 0 ? argv[i + 1] : fallback; };
const valueFlags = ['songs-out', 'port', 'limit', 'albums', 'art-size', 'db', 'out', 'art-dir', 'html'];
const ALBUMS = Number(opt('albums', 0));
const HTML = opt('html', 'albums.html');
const SONGS_OUT = opt('songs-out', 'songs.csv');
const INPUT = argv.find((a, i) => !a.startsWith('--') && !valueFlags.includes(argv[i - 1]?.slice(2)));
const LIMIT = Number(opt('limit', 0));
const ART_SIZE = Number(opt('art-size', 640));
const DB_FILE = opt('db', 'albums.db'), OUT = opt('out', 'albums.csv'), ART_DIR = opt('art-dir', 'art');

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const JOB = INPUT ? 'Merging ' + INPUT.split(/[\\/]/).pop() : flag('art') ? 'Downloading covers' : flag('tracks') ? 'Fetching tracks' : flag('cleanup') ? 'Cleanup' : null;
// Progress of the running job, written to status.json so the browser's status bar can show it.
const jobStarted = Date.now(); let statusAt = 0;
function status(step, done = null, total = null, state = 'running') {
  if (state === 'running' && Date.now() - statusAt < 700) return;
  statusAt = Date.now();
  try { writeFileSync('status.json', JSON.stringify({ pid: process.pid, job: JOB, step, done, total, state, started: jobStarted, updated: Date.now() })); } catch {}
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---------- database ----------
const db = new DatabaseSync(DB_FILE);
db.exec(`
  PRAGMA journal_mode = WAL;
  PRAGMA busy_timeout = 30000;
  CREATE TABLE IF NOT EXISTS songs (
    song_id TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending',  -- pending | done | missing
    album_id TEXT, popularity INTEGER);
  CREATE INDEX IF NOT EXISTS songs_status ON songs(status);
  CREATE INDEX IF NOT EXISTS songs_album ON songs(album_id);
  CREATE TABLE IF NOT EXISTS song_genres (song_id TEXT, genre TEXT, PRIMARY KEY (song_id, genre));
  CREATE TABLE IF NOT EXISTS albums (
    album_id TEXT PRIMARY KEY, artist TEXT, album TEXT, release_date TEXT, album_type TEXT, label TEXT,
    total_tracks INTEGER, artist_popularity INTEGER, artist_genres TEXT, art_url TEXT, art_file TEXT);
`);
const addColumn = (table, col, type) => {
  if (!db.prepare(`PRAGMA table_info(${table})`).all().some(c => c.name === col)) db.exec(`ALTER TABLE ${table} ADD COLUMN ${col} ${type}`);
};
addColumn('albums', 'removed', 'TEXT');           // why a row is left out of the output; NULL = kept
addColumn('songs', 'isrc', 'TEXT');
addColumn('albums', 'tracks_fetched', 'INTEGER');   // number of tracks stored for the album; NULL = not fetched yet
addColumn('albums', 'subgenre', 'TEXT');            // Tag 2: the artist's detailed genres, filled in by subgenres.mjs
addColumn('albums', 'genre', 'TEXT');               // the album's single genre, refreshed on every export
db.exec(`
  CREATE TABLE IF NOT EXISTS tracks (
    track_id TEXT PRIMARY KEY, album_id TEXT NOT NULL, disc_number INTEGER, track_number INTEGER, title TEXT,
    duration_ms INTEGER, popularity INTEGER, isrc TEXT, explicit INTEGER, artists TEXT);
  CREATE INDEX IF NOT EXISTS tracks_album ON tracks(album_id);
  CREATE INDEX IF NOT EXISTS tracks_pop ON tracks(popularity);
`);
addColumn('tracks', 'preview_url', 'TEXT');        // 30-second preview, looked up the first time a song is selected
addColumn('tracks', 'preview_checked', 'INTEGER'); // 1 once a lookup has been tried (so a song with no preview is not asked again)
addColumn('songs', 'single_checked', 'INTEGER');  // 1 once we've tried to trace a single's song to its album
const q = {
  addSong: db.prepare('INSERT OR IGNORE INTO songs (song_id) VALUES (?)'),
  addGenre: db.prepare('INSERT OR IGNORE INTO song_genres (song_id, genre) VALUES (?, ?)'),
  pending: db.prepare("SELECT song_id FROM songs WHERE status = 'pending'"),
  songDone: db.prepare("UPDATE songs SET status = 'done', album_id = ?, popularity = ?, isrc = ? WHERE song_id = ?"),
  songMissing: db.prepare("UPDATE songs SET status = 'missing' WHERE song_id = ?"),
  addAlbum: db.prepare(`INSERT OR IGNORE INTO albums (album_id, artist, album, release_date, album_type, label,
    total_tracks, artist_popularity, artist_genres, art_url) VALUES (?,?,?,?,?,?,?,?,?,?)`),
  needArt: db.prepare('SELECT album_id, artist, album, art_url FROM albums WHERE art_url IS NOT NULL AND art_file IS NULL AND removed IS NULL'),
  artTaken: db.prepare('SELECT 1 FROM albums WHERE art_file = ?'),
  setArt: db.prepare('UPDATE albums SET art_file = ? WHERE album_id = ?'),
};
const tx = fn => { db.exec('BEGIN'); try { fn(); db.exec('COMMIT'); } catch (e) { db.exec('ROLLBACK'); throw e; } };

// ---------- 1. read the CSV ----------
function parseCsv(text) {
  const rows = []; let row = [], cell = '', quoted = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (quoted) {
      if (c === '"') { if (text[i + 1] === '"') { cell += '"'; i++; } else quoted = false; }
      else cell += c;
    } else if (c === '"') quoted = true;
    else if (c === ',') { row.push(cell); cell = ''; }
    else if (c === '\n') { row.push(cell); rows.push(row); row = []; cell = ''; }
    else if (c !== '\r') cell += c;
  }
  if (cell || row.length) { row.push(cell); rows.push(row); }
  return rows;
}

const ID_RE = /(?:track[/:])?([A-Za-z0-9]{22})(?![A-Za-z0-9])/;

// Some lists carry Spotify's fine-grained artist genres ("indietronica,modern rock,shimmer pop") instead of
// one broad genre. Those are folded into the broad genres used elsewhere: each entry votes, most votes wins.
const GENRE_WORDS = [
  ['Hip-Hop', /hip hop|hip-hop/], ['Rap', /rap\b|trap|drill|grime/], ['R&B', /r&b|rhythm and blues|new jack swing/],
  ['Soul', /soul|motown/], ['Funk', /funk/], ['Metal', /metal/], ['Punk', /punk/], ['Indie', /indie/],
  ['Alternative', /alternative|grunge|new wave|post-/], ['Rock', /rock|british invasion|merseybeat|rockabilly/],
  ['Country', /country|nashville|bluegrass/], ['Folk', /folk|singer-songwriter/], ['Blues', /blues/],
  ['Jazz', /jazz|swing|big band|adult standards|lounge/], ['Reggaeton', /reggaeton|urbano/], ['Reggae', /reggae|dancehall/],
  ['Ska', /\bska/], ['Electronic', /electro|house|techno|edm|trance|dubstep|synth|downtempo|trip hop|big beat/],
  ['Classical', /classical|orchestra/], ['Opera', /opera/], ['Soundtrack', /soundtrack|score|broadway|show tunes|hollywood/],
  ['Pop', /pop|boy band|girl group|easy listening|mellow gold|soft/], ['Dance', /dance|disco|hi-nrg/],
  ["Children's Music", /children|nursery|lullab|kids/], ['Comedy', /comedy|novelty/],
  ['Latin', /sertanejo|pagode|samba|banda|norteñ|grupera|corrido|ranchera|mexicana|sierreñ|cumbia|bachata|merengue|mariachi|tejano|forró|forro|mpb|arrocha|vallenato|flamenco|bolero|tango|agronejo|piseiro|brega|axé|música|musica/],
  ['World', /latin|afro|world|celtic|tropical|salsa|bossa|bollywood|filmi|desi|punjabi|k-pop|j-pop|mandopop|cantopop|arab|turkish|african|india|highlife|fado|klezmer|polka/],
  ['New Age', /new age|new-age|ambient|meditation|healing|relax|sleep|white noise|nature sounds|spa|drone/],
  ['Anime', /anime|vocaloid|otacore/], ['Gospel', /gospel|christian|worship|ccm|hymn/],
  ['Acoustic', /fingerstyle|acoustic|guitar|instrumental|piano|neo-classical|neoclassical/],
];
function mainGenre(raw) {
  const value = (raw ?? '').trim().replace(/[‘’]/g, "'");
  if (!value || (!value.includes(',') && /^[A-Z]/.test(value))) return value;   // already one broad genre
  const votes = new Map();
  for (const part of value.toLowerCase().split(',')) {
    const hit = GENRE_WORDS.find(([, re]) => re.test(part))?.[0];
    if (hit) votes.set(hit, (votes.get(hit) ?? 0) + 1);
  }
  return [...votes].sort((a, b) => b[1] - a[1])[0]?.[0] ?? '';
}

function loadSongs() {
  const rows = parseCsv(readFileSync(INPUT, 'utf8').replace(/^﻿/, ''));
  const header = rows.shift().map(h => h.trim().toLowerCase());
  const sample = rows.slice(0, 50);
  // Song ID column: prefer one named like an ID, otherwise whichever column looks like Spotify IDs.
  const looksLikeIds = i => sample.filter(r => ID_RE.test(r[i] ?? '') && (r[i] ?? '').length < 80).length > sample.length * 0.8;
  let idCol = header.findIndex((h, i) => /^(track|song|spotify)?[ _]?(id|uri|url)$/.test(h) && looksLikeIds(i));
  if (idCol < 0) idCol = header.findIndex((_, i) => looksLikeIds(i));
  if (idCol < 0) throw new Error(`couldn't find a song ID column in ${INPUT} (columns: ${header.join(', ')})`);
  const genreCol = header.findIndex(h => /genre/.test(h));
  // --albums: take evenly spaced rows (so every genre is represented), with spare songs because
  // some share an album and a few aren't in the API. The surplus is trimmed after the lookup.
  const want = ALBUMS * 2, step = rows.length / want;
  const use = ALBUMS && want < rows.length ? Array.from({ length: want }, (_, i) => rows[Math.floor(i * step)])
    : LIMIT ? rows.slice(0, LIMIT) : rows;
  tx(() => {
    for (const r of use) {
      const id = r[idCol]?.match(ID_RE)?.[1];
      if (!id) continue;
      q.addSong.run(id);
      const genre = genreCol >= 0 ? mainGenre(r[genreCol]) : '';
      if (genre) q.addGenre.run(id, genre);
    }
  });
  const n = db.prepare('SELECT COUNT(*) n FROM songs').get().n;
  log(`[csv] ${use.length} rows read from "${header[idCol]}"${genreCol >= 0 ? ` + "${header[genreCol]}"` : ' (no genre column found)'} → ${n} unique songs`);
}

// ---------- 2. song → album lookup ----------
async function api(path, init, tries = 5, timeout = 120_000) {
  for (let attempt = 0; ; attempt++) {
    try {
      const res = await fetch(API + path, { ...init, signal: AbortSignal.timeout(timeout) });
      if (res.ok) return await res.json();
      if (attempt >= tries || (res.status < 500 && res.status !== 429)) throw new Error(`${path} → HTTP ${res.status}`);
    } catch (e) { if (attempt >= tries) throw e; }
    await sleep(1000 * 2 ** attempt);
  }
}

const list = arr => (arr ?? []).filter(Boolean).join(', ');
const pickImage = images => (images ?? []).find(i => i.width === ART_SIZE)?.url ?? images?.[0]?.url ?? null;

async function lookupSongs() {
  const ids = q.pending.all().map(r => r.song_id);
  if (!ids.length) return log('[lookup] nothing pending');
  const batches = [];
  for (let i = 0; i < ids.length; i += BATCH_SIZE) batches.push(ids.slice(i, i + BATCH_SIZE));
  log(`[lookup] ${ids.length} songs in ${batches.length} requests`);
  let done = 0, missing = 0, n = 0;
  await Promise.all(Array.from({ length: BATCH_CONCURRENCY }, async () => {
    for (let batch; (batch = batches.shift()); ) {
      let tracks;
      try { tracks = (await api('/batch/lookup', { method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tracks: batch }) })).tracks ?? {}; }
      catch (e) { log(`[lookup] batch failed, will retry next run: ${e.message}`); continue; }
      tx(() => {
        for (const id of batch) {
          const t = tracks[id], al = t?.album;
          if (!al?.id) { q.songMissing.run(id); missing++; continue; }
          const lead = al.artists?.[0] ?? t.artists?.[0] ?? {};
          q.addAlbum.run(al.id, list((al.artists?.length ? al.artists : t.artists).map(a => a.name)), al.name ?? null,
            al.release_date ?? null, al.type ?? null, al.label ?? null, al.total_tracks ?? null,
            lead.popularity ?? null, list(lead.genres), pickImage(al.images));
          q.songDone.run(al.id, t.popularity ?? null, t.isrc ?? null, id); done++;
        }
      });
      status('Looking up songs', done + missing, ids.length);
      if (++n % 10 === 0 || !batches.length) log(`[lookup] ${done + missing}/${ids.length} songs (${missing} not in API)`);
    }
  }));
  log(`[lookup] ${db.prepare('SELECT COUNT(*) n FROM albums').get().n} unique albums so far`);
}

function trimToAlbumLimit() {
  if (!ALBUMS) return;
  db.prepare('DELETE FROM albums WHERE album_id NOT IN (SELECT album_id FROM albums ORDER BY random() LIMIT ?)').run(ALBUMS);
  db.exec("DELETE FROM songs WHERE status != 'done' OR album_id NOT IN (SELECT album_id FROM albums)");
  db.exec('DELETE FROM song_genres WHERE song_id NOT IN (SELECT song_id FROM songs)');
  log(`[lookup] kept ${db.prepare('SELECT COUNT(*) n FROM albums').get().n} albums (--albums ${ALBUMS})`);
}

// ---------- 3. album art ----------
const clean = (s, max) => (s ?? '').replace(/[<>:"/\\|?*\u0000-\u001f]/g, ' ').replace(/\s+/g, ' ').trim()
  .slice(0, max).replace(/[. ]+$/, '') || 'Unknown';

function artName(a) {
  const base = `${clean(a.artist?.split(', ')[0], 60)} - ${clean(a.album, 100)}`;
  // Two different albums can share an artist and title (deluxe editions, reissues): keep both.
  const name = `${base}.jpg`;
  return q.artTaken.get(name) ? `${base} [${a.album_id}].jpg` : name;
}

async function downloadArt() {
  const todo = q.needArt.all();
  if (!todo.length) return log('[art] nothing to download');
  mkdirSync(ART_DIR, { recursive: true });
  log(`[art] downloading ${todo.length} covers into ${ART_DIR}/`);
  let ok = 0, failed = 0, bytes = 0;
  await Promise.all(Array.from({ length: ART_CONCURRENCY }, async () => {
    for (let a; (a = todo.shift()); ) {
      try {
        let buf;
        for (let attempt = 0; ; attempt++) {
          const res = await fetch(a.art_url, { signal: AbortSignal.timeout(60_000) }).catch(() => null);
          if (res?.ok) { buf = Buffer.from(await res.arrayBuffer()); break; }
          if (attempt >= 3) throw new Error(`HTTP ${res?.status ?? 'network error'}`);
          await sleep(1000 * 2 ** attempt);
        }
        const name = artName(a);                      // chosen and claimed without an await in between,
        q.setArt.run(name, a.album_id);               // so two workers can't pick the same file name
        writeFileSync(join(ART_DIR, name), buf);
        ok++; bytes += buf.length;
      } catch (e) { failed++; if (failed <= 10) log(`[art] ${a.album_id} failed: ${e.message}`); }
      status('Downloading covers', ok + failed, ok + failed + todo.length);
      if ((ok + failed) % 500 === 0) log(`[art] ${ok + failed} done, ${todo.length} to go (${(bytes / 1e6).toFixed(0)} MB)`);
    }
  }));
  log(`[art] ${ok} downloaded (${(bytes / 1e6).toFixed(1)} MB)${failed ? `, ${failed} failed — re-run to retry` : ''}`);
}

// ---------- every track of every album ----------
async function fetchTracks() {
  const todo = db.prepare('SELECT album_id FROM albums WHERE removed IS NULL AND tracks_fetched IS NULL').all().map(r => r.album_id);
  if (!todo.length) return log('[tracks] every album already has its tracks');
  log(`[tracks] fetching track lists for ${todo.length} albums`);
  const add = db.prepare(`INSERT OR REPLACE INTO tracks (track_id, album_id, disc_number, track_number, title, duration_ms,
    popularity, isrc, explicit, artists) VALUES (?,?,?,?,?,?,?,?,?,?)`);
  const fetched = db.prepare('UPDATE albums SET tracks_fetched = ? WHERE album_id = ?');
  const total = todo.length, attempts = new Map(); let done = 0, failed = 0, count = 0;
  await Promise.all(Array.from({ length: 5 }, async () => {
    for (let id; (id = todo.shift()); ) {
      try {
        let tracks = [];
        try { tracks = await api(`/lookup/album/${id}/tracks`, undefined, 0, 15_000) ?? []; }
        catch (e) {
          if (!/HTTP 404/.test(e.message)) {
            // The first lookup of some albums takes the site over 25 seconds, then it is quick. Rather than
            // wait, move on and come back to it at the end of the queue.
            const n = (attempts.get(id) ?? 0) + 1; attempts.set(id, n);
            if (n < 4) { todo.push(id); continue; }
            throw e;
          }
        }
        tx(() => {
          for (const t of tracks) add.run(t.id, id, t.disc_number ?? 1, t.track_number ?? null, t.name ?? null, t.duration_ms ?? null,
            t.popularity ?? null, t.isrc ?? null, t.explicit == null ? null : +t.explicit, list((t.artists ?? []).map(a => a.name)));
          fetched.run(tracks.length, id);
        });
        count += tracks.length;
      } catch (e) { failed++; if (failed <= 10) log(`[tracks] ${id} failed, will retry next run: ${e.message}`); }
      done++; status('Fetching track lists', done, total);
      if (done % 1000 === 0) log(`[tracks] ${done}/${total} albums, ${count} tracks`);
    }
  }));
  log(`[tracks] ${done - failed} albums done, ${count} tracks stored${failed ? `, ${failed} failed — re-run to retry` : ''}`);
}

// ---------- cover on demand ----------
const saving = new Map();   // album_id → download in progress, so a cover is never fetched twice at once
function ensureCover(id) {
  const a = db.prepare('SELECT album_id, artist, album, art_url, art_file FROM albums WHERE album_id = ?').get(id);
  if (!a) return Promise.resolve(null);
  if (a.art_file && existsSync(join(ART_DIR, a.art_file))) return Promise.resolve(a.art_file);
  if (!a.art_url) return Promise.resolve(null);
  if (!saving.has(id)) saving.set(id, (async () => {
    const res = await fetch(a.art_url, { signal: AbortSignal.timeout(60_000) });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const buf = Buffer.from(await res.arrayBuffer());
    mkdirSync(ART_DIR, { recursive: true });
    const name = artName(a);
    q.setArt.run(name, id);
    writeFileSync(join(ART_DIR, name), buf);
    log(`[cover] saved ${ART_DIR}/${name}`);
    scheduleSongsExport();
    return name;
  })().finally(() => saving.delete(id)));
  return saving.get(id);
}

function readStatus() {
  const out = { albums: db.prepare('SELECT COUNT(*) n FROM albums WHERE removed IS NULL').get().n,
    covers: db.prepare('SELECT COUNT(*) n FROM albums WHERE removed IS NULL AND art_file IS NOT NULL').get().n,
    songs: db.prepare('SELECT COALESCE(SUM(tracks_fetched), 0) n FROM albums WHERE removed IS NULL').get().n, built: pageBuilt };
  try {
    const st = JSON.parse(readFileSync('status.json', 'utf8'));
    let alive = false; try { process.kill(st.pid, 0); alive = st.pid !== process.pid; } catch {}
    out.job = { ...st, state: st.state === 'running' && !alive ? 'stopped' : st.state };
  } catch {}
  // A job started before status reporting existed only has its log: show the newest log's last progress line.
  if (!out.job || out.job.state !== 'running') {
    const logs = readdirSync('.').filter(f => f.endsWith('.log')).map(f => ({ f, t: statSync(f).mtimeMs })).sort((a, b) => b.t - a.t);
    if (logs[0] && Date.now() - logs[0].t < 30 * 60_000 && logs[0].t > (out.job?.updated ?? 0) + 10_000) {
      const last = readFileSync(logs[0].f, 'utf8').trim().split(/\r?\n/).filter(l => !l.includes("couldn't trace")).pop() ?? '';
      const m = last.match(/(\d+)\/(\d+)/);
      out.job = { job: logs[0].f.replace('.log', ''), step: last.replace(/^\S+\s+/, ''), done: m ? +m[1] : null, total: m ? +m[2] : null, state: 'running', updated: logs[0].t };
    }
  }
  return out;
}

// Preview of a song, fetched the first time the song is selected and then remembered. Nothing is downloaded:
// only the address of the 30-second clip is stored. Spotify's own player page is asked first (exact match by
// song ID); if it has no clip, the iTunes catalogue is searched by artist and title.
const plain = v => (v ?? '').normalize('NFD').toLowerCase().replace(/[^a-z0-9]+/g, '');
async function ensurePreview(id) {
  const t = db.prepare('SELECT t.preview_url, t.preview_checked, t.title, a.artist FROM tracks t JOIN albums a USING (album_id) WHERE t.track_id = ?').get(id);
  if (!t) return null;
  if (t.preview_url || t.preview_checked) return t.preview_url;
  let url = null, asked = false;
  try {
    const res = await fetch('https://open.spotify.com/embed/track/' + id, { headers: { 'user-agent': 'Mozilla/5.0' }, signal: AbortSignal.timeout(20_000) });
    if (res.ok) {
      asked = true;
      // The page embeds its data as JSON: ..."audioPreview":{"url":"https://p.scdn.co/mp3-preview/..."}...
      const html = await res.text(), i = html.indexOf('"audioPreview"'), j = i < 0 ? -1 : html.indexOf('https:', i);
      if (j > 0 && j - i < 40) url = html.slice(j, html.indexOf('"', j));
    }
  } catch {}
  if (!url) {
    try {
      const lead = t.artist.split(', ')[0];
      const res = await fetch('https://itunes.apple.com/search?media=music&entity=song&limit=5&term=' + encodeURIComponent(lead + ' ' + t.title), { signal: AbortSignal.timeout(20_000) });
      if (res.ok) {
        asked = true;
        const hit = ((await res.json()).results ?? []).find(r => r.previewUrl && plain(r.trackName) === plain(t.title) && plain(r.artistName).includes(plain(lead)));
        url = hit?.previewUrl ?? null;
      }
    } catch {}
  }
  // A failed request (offline, timeout) is not recorded, so the song is tried again next time.
  if (url || asked) db.prepare('UPDATE tracks SET preview_url = ?, preview_checked = 1 WHERE track_id = ?').run(url, id);
  if (url) scheduleSongsExport();
  return url;
}

/** A random song of an artist or of one album that has a preview (a few are tried), for auto-play on the Artists and Albums tabs. */
async function randomSong(params) {
  const album = params.get('album');
  const picks = db.prepare(`SELECT t.track_id AS id, t.title, a.album FROM tracks t JOIN albums a USING (album_id)
    WHERE a.removed IS NULL AND ${album ? 'a.album_id' : 'a.artist'} = ? ORDER BY random() LIMIT 4`).all(album ?? params.get('artist') ?? '');
  for (const p of picks) { const url = await ensurePreview(p.id); if (url) return { ...p, url }; }
  return { url: null };
}

const pageBuilt = Date.now();
function serve() {
  const port = Number(opt('port', process.env.PORT || 4173));
  createServer(async (req, res) => {
    const send = (code, type, body) => { res.writeHead(code, { 'content-type': type, 'cache-control': 'no-store' }); res.end(body); };
    try {
      const path = decodeURIComponent(new URL(req.url, 'http://x').pathname);
      const m = path.match(/^\/(cover|cover-info)\/([A-Za-z0-9]{22})$/);
      if (path === '/') return send(200, 'text/html; charset=utf-8', readFileSync(HTML));
      if (path === '/api/songs') return send(200, 'application/json', JSON.stringify(querySongs(new URL(req.url, 'http://x').searchParams)));
      if (path === '/' + BLANK_MP3) { ensureBlankMp3(); return send(200, 'audio/mpeg', readFileSync(BLANK_MP3)); }
      if (path === '/status') return send(200, 'application/json', JSON.stringify(readStatus()));
      if (path === '/api/random-song') return send(200, 'application/json', JSON.stringify(await randomSong(new URL(req.url, 'http://x').searchParams)));
      if (path.startsWith('/preview/')) return send(200, 'application/json', JSON.stringify({ url: await ensurePreview(path.slice(9)) }));
      if (!m) return send(404, 'text/plain', 'not found');
      const file = await ensureCover(m[2]);
      if (m[1] === 'cover-info') return send(200, 'application/json', JSON.stringify({ file: file ? `${ART_DIR}/${file}` : null }));
      return file ? send(200, 'image/jpeg', readFileSync(join(ART_DIR, file))) : send(404, 'text/plain', 'no cover');
    } catch (e) { send(502, 'text/plain', String(e.message)); }
  }).listen(port, '127.0.0.1', () => log(`[serve] album browser at http://localhost:${port}  (Ctrl+C to stop)`));
}

// ---------- 4. export ----------
// ---------- cleanup ----------
// Rows are never deleted: albums.removed records why a row is left out, so any rule can be undone.
const mark = (reason, where, ...args) => db.prepare(`UPDATE albums SET removed = ? WHERE removed IS NULL AND ${where}`).run(reason, ...args).changes;

async function resolveSingles() {
  const todo = db.prepare(`SELECT s.song_id, s.isrc, s.popularity, a.artist FROM songs s JOIN albums a USING (album_id)
    WHERE a.album_type = 'single' AND a.removed IS NULL AND s.single_checked IS NULL`).all();
  if (todo.length) {
    // Songs looked up before ISRCs were stored need theirs fetched first.
    const noIsrc = todo.filter(s => !s.isrc);
    const setIsrc = db.prepare('UPDATE songs SET isrc = ? WHERE song_id = ?');
    for (let i = 0; i < noIsrc.length; i += BATCH_SIZE) {
      const part = noIsrc.slice(i, i + BATCH_SIZE);
      const tracks = (await api('/batch/lookup', { method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ tracks: part.map(s => s.song_id) }) })).tracks ?? {};
      tx(() => { for (const s of part) { s.isrc = tracks[s.song_id]?.isrc ?? null; if (s.isrc) setIsrc.run(s.isrc, s.song_id); } });
      status('Singles: fetching recording codes', i + part.length, noIsrc.length);
      if ((i / BATCH_SIZE) % 10 === 9) log(`[singles] recording codes fetched for ${i + part.length}/${noIsrc.length} songs`);
    }
    const move = db.prepare('UPDATE songs SET album_id = ?, popularity = ?, single_checked = 1 WHERE song_id = ?');
    const checked = db.prepare('UPDATE songs SET single_checked = 1 WHERE song_id = ?');
    const batches = [];
    for (let i = 0; i < todo.length; i += 40) batches.push(todo.slice(i, i + 40));
    log(`[singles] tracing ${todo.length} songs from singles to albums (${batches.length} requests)`);
    let moved = 0, seen = 0, n = 0;
    await Promise.all(Array.from({ length: 3 }, async () => {
      for (let batch; (batch = batches.shift()); ) {
        let found;
        try { found = (await api('/batch/lookup', { method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ isrcs: [...new Set(batch.map(s => s.isrc).filter(Boolean))] }) }, 1)).isrcs ?? {}; }
        catch (e) {
          // A few recordings have so many releases that the request times out: halve the batch until
          // the slow one is isolated, then give up on just that song.
          if (batch.length > 1) { batches.push(batch.slice(0, batch.length >> 1), batch.slice(batch.length >> 1)); continue; }
          log(`[singles] couldn't trace ${batch[0].song_id}: ${e.message}`); found = {};
        }
        tx(() => {
          for (const s of batch) {
            seen++;
            const lead = s.artist?.split(', ')[0].toLowerCase();
            // Same recording on a full album by the same artist; if several, the most popular, then the earliest.
            const best = (found[s.isrc] ?? [])
              .filter(t => t.album?.type === 'album' && t.album.artists?.some(a => a.name?.toLowerCase() === lead)
                && !/^various artists/i.test(t.album.artists[0]?.name ?? ''))
              .sort((a, b) => (b.popularity ?? 0) - (a.popularity ?? 0) || (a.album.release_date ?? '').localeCompare(b.album.release_date ?? ''))[0];
            if (!best) { checked.run(s.song_id); continue; }
            const al = best.album, la = al.artists[0] ?? {};
            q.addAlbum.run(al.id, list(al.artists.map(a => a.name)), al.name ?? null, al.release_date ?? null, al.type, al.label ?? null,
              al.total_tracks ?? null, la.popularity ?? null, list(la.genres), pickImage(al.images));
            move.run(al.id, Math.max(s.popularity ?? 0, best.popularity ?? 0), s.song_id); moved++;
          }
        });
        status('Singles: tracing to parent albums', seen, todo.length);
        if (++n % 10 === 0 || !batches.length) log(`[singles] ${seen}/${todo.length} songs checked, ${moved} moved to an album`);
      }
    }));
  }
  // A single is finished with once every song on it has been checked (moved songs no longer point at it).
  return mark('single', `album_type = 'single' AND NOT EXISTS (SELECT 1 FROM songs s WHERE s.album_id = albums.album_id AND s.single_checked IS NULL)`);
}

function removeDuplicates() {
  const rows = db.prepare(`
    SELECT a.album_id, lower(trim(a.artist)) || char(31) || lower(trim(a.album)) AS k
    FROM albums a LEFT JOIN songs s USING (album_id)
    WHERE a.removed IS NULL AND coalesce(a.album, '') != ''
    GROUP BY a.album_id
    ORDER BY k, MAX(s.popularity) DESC, COUNT(s.song_id) DESC, (a.art_file IS NULL), a.release_date, a.album_id`).all();
  const repoint = db.prepare('UPDATE songs SET album_id = ? WHERE album_id = ?');
  let keep = null, n = 0;
  tx(() => {
    for (const r of rows) {
      if (keep?.k !== r.k) { keep = r; continue; }   // first of each group (most popular) is the one kept
      repoint.run(keep.album_id, r.album_id);
      n += mark(`duplicate of ${keep.album_id}`, 'album_id = ?', r.album_id);
    }
  });
  return n;
}

async function cleanup() {
  const various = mark('various artists', "artist LIKE 'Various Artists%'");
  const singles = await resolveSingles();
  const dupes = removeDuplicates();
  // Covers already downloaded for removed albums are moved aside rather than deleted.
  let movedArt = 0;
  for (const a of db.prepare('SELECT album_id, art_file FROM albums WHERE removed IS NOT NULL AND art_file IS NOT NULL').all()) {
    const from = join(ART_DIR, a.art_file);
    if (existsSync(from)) { mkdirSync(`${ART_DIR}-removed`, { recursive: true }); renameSync(from, join(`${ART_DIR}-removed`, a.art_file)); movedArt++; }
    db.prepare('UPDATE albums SET art_file = NULL WHERE album_id = ?').run(a.album_id);
  }
  const left = db.prepare('SELECT COUNT(*) n FROM albums WHERE removed IS NULL').get().n;
  log(`[cleanup] removed this run: ${various} various-artists, ${singles} singles, ${dupes} duplicates` +
    (movedArt ? `; ${movedArt} covers moved to ${ART_DIR}-removed/` : '') + ` → ${left} albums kept`);
}

function exportCsv() {
  if (JOB) status('Rebuilding the album list');
  db.exec(`CREATE TEMP TABLE IF NOT EXISTS genre_size AS SELECT genre, COUNT(*) n FROM song_genres GROUP BY genre`);
  const rows = db.prepare(`
    SELECT a.artist AS "Artist", a.album AS "Album", substr(a.release_date, 1, 4) AS "Release Year",
      MAX(s.popularity) AS "Popularity",
      -- majority genre: the one most of the album's listed songs carry; ties go to the rarer (more specific) genre
      (SELECT g.genre FROM songs s2 JOIN song_genres g USING (song_id) WHERE s2.album_id = a.album_id
        GROUP BY g.genre ORDER BY COUNT(*) DESC, (SELECT n FROM genre_size z WHERE z.genre = g.genre), g.genre LIMIT 1) AS "Genre",
      a.art_file AS "Album Art", a.album_id AS "Album ID", a.art_url AS "Album Art URL",
      COUNT(s.song_id) AS "Songs In List", a.total_tracks AS "Album Tracks", a.album_type AS "Album Type",
      a.release_date AS "Release Date", a.label AS "Label", a.artist_popularity AS "Artist Popularity",
      a.artist_genres AS "Artist Genres", a.subgenre AS "Subgenre"
    FROM albums a LEFT JOIN songs s USING (album_id)
    WHERE a.removed IS NULL
    GROUP BY a.album_id ORDER BY "Popularity" DESC, a.artist, a.album`).all();
  if (!rows.length) return log('[export] no albums yet');
  for (const r of rows) {
    if (r['Album Art']) r['Album Art'] = `${ART_DIR}/${r['Album Art']}`;
    // Albums from lists with no genre column fall back to the lead artist's Spotify genres.
    if (!r['Genre'] && r['Artist Genres']) r['Genre'] = mainGenre(r['Artist Genres'] + ',') || null;
  }
  // Albums still without a genre take the artist's: the commonest genre of their other albums,
  // else the one genres.mjs looked up for artists who have no genre anywhere.
  const tally = new Map();
  for (const r of rows) if (r['Genre']) { const m = tally.get(r['Artist']) ?? new Map(); m.set(r['Genre'], (m.get(r['Genre']) ?? 0) + 1); tally.set(r['Artist'], m); }
  const looked = new Map(db.prepare("SELECT 1 FROM sqlite_master WHERE name = 'artist_genre'").get()
    ? db.prepare('SELECT artist, genre FROM artist_genre WHERE genre IS NOT NULL').all().map(g => [g.artist, g.genre]) : []);
  let filled = 0;
  for (const r of rows) {
    if (r['Genre']) continue;
    const own = tally.get(r['Artist']);
    r['Genre'] = (own ? [...own].sort((a, b) => b[1] - a[1])[0][0] : looked.get(r['Artist'])) ?? null;
    if (r['Genre']) filled++;
  }
  if (filled) log(`[export] ${filled} albums took their genre from the artist`);
  const cell = v => v == null ? '' : /[",\r\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v);
  writeFileSync(OUT, '﻿' + [Object.keys(rows[0]).join(','), ...rows.map(r => Object.values(r).map(cell).join(','))].join('\r\n') + '\r\n');
  const withArt = rows.filter(r => r['Album Art'] && existsSync(r['Album Art'])).length;
  log(`[export] ${rows.length} albums written to ${OUT} (${withArt} with a local cover)`);
  // Each album's genre is stored so the song database can carry it.
  const setGenre = db.prepare('UPDATE albums SET genre = ?1 WHERE album_id = ?2 AND genre IS NOT ?1');
  tx(() => { for (const r of rows) setGenre.run(r['Genre'] ?? null, r['Album ID']); });
  exportSongs();
  // Artist locations come from locations.mjs (Wikidata); the table is absent until that has run.
  // artist_display is the tidied version written by locations-clean.mjs; it is used when it exists and has rows.
  const table = n => db.prepare('SELECT 1 FROM sqlite_master WHERE name = ?').get(n) && db.prepare(`SELECT 1 FROM ${n} LIMIT 1`).get();
  const hasLoc = table('artist_display') ? 'artist_display' : table('artist_locations') ? 'artist_locations' : null;
  const locations = new Map(hasLoc ? db.prepare(`SELECT artist, location FROM ${hasLoc}`).all().map(l => [l.artist, l.location]) : []);
  const artists = new Map();
  for (const r of rows) {
    const a = artists.get(r['Artist']) ?? { pop: null, genres: new Set() };
    if (r['Artist Popularity'] != null && (a.pop == null || r['Artist Popularity'] > a.pop)) a.pop = r['Artist Popularity'];
    if (r['Genre']) a.genres.add(r['Genre']);
    artists.set(r['Artist'], a);
  }
  const artistLines = [...artists].sort((x, y) => (y[1].pop ?? -1) - (x[1].pop ?? -1))
    .map(([name, a]) => [name, a.pop, [...a.genres].sort().join(', '), locations.get(name) ?? ''].map(cell).join(','));
  writeFileSync('artists.csv', String.fromCharCode(0xFEFF) + ['Artist,Popularity,Genres,Location', ...artistLines].join('\r\n') + '\r\n');
  log(`[export] ${artists.size} artists written to artists.csv (${[...artists.keys()].filter(n => locations.get(n)).length} with a location)`);
  writeFileSync(HTML, browserPage(rows, locations));
  log(`[export] browser written to ${HTML}`);
}

// ---------- song database ----------
// One row per track of every kept album, in the column layout of the older Ponytail database.
const SONG_HEADER = ['Track', 'Title', 'Artist', 'Album', 'Year', 'Length', 'Last Modified', 'Filename', 'Cover', 'Tag 1 (Genre)',
  'Tag 2 (Subgenre)', 'Tag 3 (Similar Artist)', 'Tag 4 (Mood)', 'Tag 5 (extra of any of the other tags)', 'Song Tag', 'Popularity',
  'Location', 'thumbUp', 'thumbDown', 'skips', 'plays', 'avgPlaytime', 'usertag1', 'preview_url'];
const BLANK_MP3 = 'bin/mp3/blank.mp3';
const today = () => { const d = new Date(); return `${d.getMonth() + 1}/${d.getDate()}/${d.getFullYear()}`; };

/** A second of silence, so every row has a playable file: 40 empty MPEG-1 Layer III frames (128 kbps, 44.1 kHz, mono). */
function ensureBlankMp3() {
  if (existsSync(BLANK_MP3)) return;
  mkdirSync('bin/mp3', { recursive: true });
  const frame = Buffer.alloc(417); frame.set([0xff, 0xfb, 0x90, 0xc0]);
  writeFileSync(BLANK_MP3, Buffer.concat(Array(40).fill(frame)));
  log(`[export] created ${BLANK_MP3}`);
}

function exportSongs() {
  const total = db.prepare('SELECT COUNT(*) n FROM tracks t JOIN albums a USING (album_id) WHERE a.removed IS NULL').get().n;
  if (!total) return;
  ensureBlankMp3();
  const cell = v => v == null ? '' : /[";\r\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v);
  const date = today(), fd = openSync(SONGS_OUT, 'w');
  let chunk = [SONG_HEADER.join(';')], n = 0;
  const flush = () => { writeSync(fd, chunk.join('\r\n') + '\r\n'); chunk = []; };
  // Cover stays empty until that album's art has been saved; saving a cover triggers a rewrite of this file.
  for (const r of db.prepare(`
      SELECT t.track_number, t.title, a.artist, a.album, substr(a.release_date, 1, 4) AS year, t.duration_ms, a.art_file, a.genre, a.subgenre, t.popularity, t.preview_url
      FROM tracks t JOIN albums a USING (album_id) WHERE a.removed IS NULL
      ORDER BY a.artist COLLATE NOCASE, a.album COLLATE NOCASE, a.album_id, t.disc_number, t.track_number`).iterate()) {
    chunk.push([r.track_number, r.title, r.artist, r.album, r.year, r.duration_ms, date, BLANK_MP3, r.art_file ? `${ART_DIR}/${r.art_file}` : '',
      r.genre, r.subgenre, '', '', '', '', r.popularity, '', 0, 0, 0, 0, 0, '', r.preview_url].map(cell).join(';'));
    if (++n % 20000 === 0) flush();
  }
  flush(); closeSync(fd);
  log(`[export] ${n} songs written to ${SONGS_OUT}`);
}

// Saving a cover fills in the Cover field of that album's songs: the file is rewritten once covers stop arriving.
let songsTimer = null;
function scheduleSongsExport() {
  clearTimeout(songsTimer);
  songsTimer = setTimeout(() => { try { exportSongs(); } catch (e) { log(`[export] songs rewrite failed: ${e.message}`); } }, 60_000);
}

const SONG_SORT = { track: 't.track_number', title: 't.title COLLATE NOCASE', artist: 'a.artist COLLATE NOCASE', album: 'a.album COLLATE NOCASE',
  year: 'a.release_date', length: 't.duration_ms', pop: 't.popularity', genre: 'a.genre', subgenre: 'a.subgenre', cover: 'a.art_file' };
const songCounts = new Map();
function querySongs(p) {
  const where = ['a.removed IS NULL'], args = [];
  const q = (p.get('q') ?? '').trim(), g = (p.get('g') ?? '').trim(), pop = Number(p.get('p')) || 0;
  if (q) { where.push('(t.title LIKE ? OR a.artist LIKE ? OR a.album LIKE ?)'); args.push(`%${q}%`, `%${q}%`, `%${q}%`); }
  if (g) { where.push('(a.genre LIKE ? OR a.subgenre LIKE ?)'); args.push(`%${g}%`, `%${g}%`); }
  if (pop > 0) { where.push('t.popularity >= ?'); args.push(pop); }
  const from = `FROM tracks t JOIN albums a USING (album_id) WHERE ${where.join(' AND ')}`;
  const sort = SONG_SORT[p.get('sort')] ?? SONG_SORT.pop, dir = p.get('dir') === 'asc' ? 'ASC' : 'DESC';
  const offset = Math.max(0, Number(p.get('offset')) || 0), limit = Math.min(500, Number(p.get('limit')) || 200);
  const out = { offset };
  if (offset === 0) {
    // Counting 700,000 rows takes a moment, so each filter's count is remembered while the server runs.
    const key = JSON.stringify(args.concat(where.length));
    if (!songCounts.has(key)) songCounts.set(key, db.prepare(`SELECT COUNT(*) n ${from}`).get(...args).n);
    if (!songCounts.has('all')) songCounts.set('all', where.length === 1 ? songCounts.get(key)
      : db.prepare('SELECT COUNT(*) n FROM tracks t JOIN albums a USING (album_id) WHERE a.removed IS NULL').get().n);
    out.total = songCounts.get(key); out.grand = songCounts.get('all');
  }
  const date = today();
  out.rows = db.prepare(`SELECT t.track_id AS id, t.album_id AS albumId, t.track_number AS track, t.title, a.artist, a.album,
      substr(a.release_date, 1, 4) AS year, t.duration_ms AS length, t.popularity AS pop, a.genre, a.subgenre, a.art_file AS cover, t.preview_url AS preview
    ${from} ORDER BY ${dir === 'DESC' ? '' : sort + ' IS NULL, '}${sort} ${dir}, a.album_id, t.disc_number, t.track_number LIMIT ? OFFSET ?`).all(...args, limit, offset)
    .map(r => ({ ...r, cover: r.cover ? `${ART_DIR}/${r.cover}` : '', modified: date, filename: BLANK_MP3 }));
  return out;
}

function browserPage(rows, locations = new Map()) {
  const locs = JSON.stringify(Object.fromEntries([...locations].filter(l => l[1]))).replace(/</g, '\\u003c');
  const data = JSON.stringify(rows.map(r => ({
    id: r['Album ID'], artist: r['Artist'] ?? '', album: r['Album'] ?? '', year: r['Release Year'], pop: r['Popularity'],
    genre: r['Genre'] ?? '', art: r['Album Art'], url: r['Album Art URL'], type: r['Album Type'],
    date: r['Release Date'], label: r['Label'], tracks: r['Album Tracks'], songs: r['Songs In List'],
    artistPop: r['Artist Popularity'], artistGenres: r['Artist Genres'], subgenre: r['Subgenre'] ?? '',
  }))).replace(/</g, '\\u003c');
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Music Database</title>
<style>
  :root { --bg:#f6f5f2; --panel:#fff; --ink:#1b1b1f; --mute:#6b6b76; --line:#e2e0da; --accent:#1a7f4b; --chip:#eceae4; --sel:#dff1e7; --head:#eceae4; }
  @media (prefers-color-scheme: dark) { :root { --bg:#121214; --panel:#1c1c20; --ink:#ececf0; --mute:#9a9aa6; --line:#2e2e35; --accent:#4cc38a; --chip:#2a2a31; --sel:#1d3a2c; --head:#24242a; } }
  * { box-sizing: border-box; }
  html, body { height:100%; }
  body { margin:0; background:var(--bg); color:var(--ink); font:13px/1.4 system-ui, "Segoe UI", sans-serif; display:flex; flex-direction:column; }
  header { padding:10px 16px; display:flex; flex-wrap:wrap; gap:8px 16px; align-items:end; border-bottom:1px solid var(--line); }
  #tabs { display:flex; gap:2px; margin:0 8px 1px 0; background:var(--chip); border-radius:8px; padding:3px; }
  #tabs button { font:inherit; font-weight:600; font-size:14px; color:var(--mute); background:none; border:0; border-radius:6px; padding:5px 14px; cursor:pointer; }
  #tabs button.on { background:var(--panel); color:var(--ink); }
  label { display:flex; flex-direction:column; gap:3px; color:var(--mute); font-size:11px; }
  input[type=text] { font:inherit; color:var(--ink); background:var(--panel); border:1px solid var(--line); border-radius:6px; padding:6px 10px; width:210px; max-width:100%; }
  input[type=range] { width:180px; accent-color:var(--accent); margin:7px 0; }
  #count { color:var(--mute); margin:0 0 6px auto; font-variant-numeric:tabular-nums; }
  #wrap { flex:1; min-height:0; display:flex; }
  footer { display:none; align-items:center; gap:12px; padding:7px 16px; border-top:1px solid var(--line); background:var(--head); font-size:12px; white-space:nowrap; }
  footer.on { display:flex; }
  #sdot { width:8px; height:8px; border-radius:50%; background:var(--mute); flex:none; }
  footer.run #sdot { background:var(--accent); animation:pulse 1.2s infinite; }
  @keyframes pulse { 50% { opacity:.3; } }
  #stext { overflow:hidden; text-overflow:ellipsis; flex:0 1 auto; }
  #sbar { flex:1 1 120px; min-width:60px; height:6px; border-radius:3px; background:var(--line); overflow:hidden; visibility:hidden; }
  footer.run #sbar { visibility:visible; }
  #sfill { height:100%; width:0; background:var(--accent); transition:width .4s; }
  footer.busy #sfill { width:35%; animation:slide 1.4s infinite linear; }
  @keyframes slide { from { margin-left:-35%; } to { margin-left:100%; } }
  #sright { color:var(--mute); margin-left:auto; font-variant-numeric:tabular-nums; }
  #reload { display:none; font:inherit; color:#fff; background:var(--accent); border:0; border-radius:5px; padding:3px 10px; cursor:pointer; }
  #sheet { flex:1; min-width:0; overflow:auto; position:relative; background:var(--panel); }
  .row { display:grid; grid-template-columns:var(--cols); min-width:var(--minw); height:30px; }
  #head { position:sticky; top:0; z-index:1; background:var(--head); font-weight:600; border-bottom:1px solid var(--line); }
  #head div { cursor:pointer; user-select:none; }
  #body { position:relative; min-width:var(--minw); }
  #body .row { position:absolute; left:0; right:0; cursor:pointer; border-bottom:1px solid var(--line); }
  #body .row:hover { background:var(--chip); }
  #body .row.sel { background:var(--sel); }
  #body .row.wait { color:var(--mute); cursor:default; }
  .row div { padding:5px 10px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; border-right:1px solid var(--line); }
  .num { text-align:right; font-variant-numeric:tabular-nums; }
  .empty { padding:40px; color:var(--mute); text-align:center; position:sticky; left:0; }
  aside { width:min(380px, 100vw); flex:none; background:var(--panel); border-left:1px solid var(--line); padding:16px; overflow-y:auto; display:none; }
  body.open aside { display:block; }
  @media (max-width: 760px) { body.open aside { position:fixed; inset:0; z-index:3; width:auto; } }
  aside img { width:100%; aspect-ratio:1; object-fit:cover; border-radius:6px; background:var(--chip); display:block; }
  aside h2 { margin:14px 0 2px; font-size:18px; overflow-wrap:anywhere; }
  aside .by { color:var(--mute); margin-bottom:12px; overflow-wrap:anywhere; }
  aside audio { width:100%; margin:0 0 14px; }
  dl { display:grid; grid-template-columns:auto 1fr; gap:6px 14px; margin:0 0 14px; }
  dt { color:var(--mute); } dd { margin:0; overflow-wrap:anywhere; }
  #close { float:right; border:0; background:none; color:var(--mute); font-size:22px; cursor:pointer; line-height:1; padding:0 4px 8px; }
  a { color:var(--accent); }
</style></head><body>
<header><div id="tabs"><button data-tab="albums" class="on">Albums</button><button data-tab="songs">Songs</button><button data-tab="artists">Artists</button></div>
  <label>Genre<input id="g" type="text" list="genres" placeholder="Any genre" autocomplete="off"></label>
  <datalist id="genres"></datalist>
  <label><span id="qlabel">Album or artist</span><input id="q" type="text" placeholder="Any album or artist" autocomplete="off" spellcheck="false"></label>
  <label><span>Popularity: <b id="pv">0</b> or higher</span><input id="p" type="range" min="0" max="100" value="0"></label>
  <label style="flex-direction:row;align-items:center;gap:6px;cursor:pointer" title="Play the preview as soon as a song is selected; selecting an artist plays one of their songs at random"><input id="auto" type="checkbox"> <span>Auto-play</span></label>
  <span id="count"></span></header>
<div id="wrap"><div id="sheet"><div id="head" class="row"></div><div id="body"></div></div><aside id="panel"></aside></div>
<footer id="status"><span id="sdot"></span><span id="stext"></span><div id="sbar"><div id="sfill"></div></div><button id="reload">Reload to see new data</button><span id="sright"></span></footer>
<script>
const DATA = ${data};
const ROW = 30, PAGE = 200, $ = id => document.getElementById(id);
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
// Served by "node albums.mjs --serve", /cover/<id> saves the cover to disk the first time an album is viewed.
// Opened as a plain file there is no server to save it, so the cover just loads from Spotify.
const LIVE = location.protocol !== 'file:';
const VIEWS = {
  albums: { noun: 'albums', qlabel: 'Album or artist', sortKey: 'pop', dir: -1, minw: '1040px',
    grid: 'minmax(140px,1.3fr) minmax(160px,1.6fr) 60px 90px minmax(110px,1fr) 90px 60px minmax(120px,1fr) 210px',
    cols: [['artist','Artist'],['album','Album'],['year','Year',1],['pop','Popularity',1],['genre','Genre'],['type','Type'],['tracks','Tracks',1],['label','Label'],['id','Album ID']] },
  songs: { noun: 'songs', qlabel: 'Song, album or artist', sortKey: 'pop', dir: -1, minw: '1960px',
    grid: '60px minmax(170px,1.6fr) minmax(130px,1.2fr) minmax(150px,1.4fr) 60px 90px 90px minmax(110px,0.9fr) minmax(200px,1.6fr) minmax(170px,1.3fr) 110px 150px minmax(200px,1.2fr)',
    cols: [['track','Track',1],['title','Title'],['artist','Artist'],['album','Album'],['year','Year',1],['length','Length',1],['pop','Popularity',1],['genre','Tag 1 (Genre)'],['subgenre','Tag 2 (Subgenre)'],['cover','Cover'],['modified','Last Modified',0,1],['filename','Filename',0,1],['preview','preview_url',0,1]] },
};
VIEWS.artists = { noun: 'artists', qlabel: 'Artist', sortKey: 'pop', dir: -1, minw: '700px',
  grid: 'minmax(200px,1.2fr) 100px minmax(260px,2fr) minmax(120px,0.8fr)',
  cols: [['artist','Artist'],['pop','Popularity',1],['genres','Genres'],['location','Location']] };
const LOCS = ${locs};
const byId = new Map(DATA.map(a => [a.id, a]));
// Artists are derived from the album list: one row per artist credit, with every genre their albums carry.
const ARTISTS = (() => {
  const m = new Map();
  for (const a of DATA) {
    let r = m.get(a.artist);
    if (!r) m.set(a.artist, r = { id: a.artist, artist: a.artist, pop: null, g: new Set(), albums: [], location: LOCS[a.artist] || '' });
    if (a.artistPop != null && (r.pop == null || a.artistPop > r.pop)) r.pop = a.artistPop;
    if (a.genre) r.g.add(a.genre);
    r.albums.push(a);
  }
  return [...m.values()].map(r => ({ ...r, genres: [...r.g].sort().join(', '), genre: [...r.g].sort().join(', '), album: '' }));
})();
for (const a of ARTISTS) { a._a = a.artist.toLowerCase(); a._b = ''; a._g = a.genres.toLowerCase(); }
for (const a of DATA) { a._a = a.artist.toLowerCase(); a._b = a.album.toLowerCase(); a._g = (a.genre + ' ' + a.subgenre).toLowerCase(); }
$('genres').innerHTML = [...new Set(DATA.map(a => a.genre).filter(Boolean))].sort().map(g => '<option value="' + esc(g) + '">').join('');
let tab = 'albums', list = [], count = 0, selected = null;
let pages = new Map(), version = 0, songsError = '';   // songs are fetched from the server a page at a time
const V = () => VIEWS[tab];

function apply() {
  const v = V(), q = $('q').value.trim(), g = $('g').value.trim(), p = +$('p').value;
  $('pv').textContent = p;
  $('head').innerHTML = v.cols.map(c => '<div data-k="' + (c[3] ? '' : c[0]) + '"' + (c[2] ? ' class="num"' : '') + '>' + c[1] + (c[0] === v.sortKey ? (v.dir > 0 ? ' ▲' : ' ▼') : '') + '</div>').join('');
  if (tab !== 'songs') {
    const ql = q.toLowerCase(), gl = g.toLowerCase(), source = tab === 'albums' ? DATA : ARTISTS;
    list = source.filter(a => (!ql || a._a.includes(ql) || a._b.includes(ql)) && (!gl || a._g.includes(gl)) && (p === 0 || (a.pop ?? -1) >= p));
    const num = v.cols.find(c => c[0] === v.sortKey)[2];
    list.sort((a, b) => { const x = a[v.sortKey], y = b[v.sortKey];
      if (x == null || x === '') return 1; if (y == null || y === '') return -1;
      return v.dir * (num ? x - y : String(x).localeCompare(String(y))); });
    setCount(list.length, source.length);
  } else {
    pages = new Map(); version++; songsError = LIVE ? '' : 'The Songs tab reads from the database, so it needs the server: run "node albums.mjs --serve" and open http://localhost:4173.';
    if (LIVE) loadPage(0);
    else setCount(0, 0);
  }
  $('sheet').scrollTop = 0; draw();
}
function setCount(n, total) {
  count = n; $('count').textContent = n.toLocaleString() + ' of ' + total.toLocaleString() + ' ' + V().noun;
  $('body').style.height = Math.max(n * ROW, 1) + 'px';
}
function songsUrl(offset) {
  const v = VIEWS.songs, u = new URLSearchParams({ q: $('q').value.trim(), g: $('g').value.trim(), p: $('p').value, sort: v.sortKey, dir: v.dir > 0 ? 'asc' : 'desc', offset, limit: PAGE });
  return '/api/songs?' + u;
}
async function loadPage(n) {
  if (pages.has(n)) return;
  pages.set(n, null);
  const mine = version, res = await fetch(songsUrl(n * PAGE)).then(r => r.json()).catch(() => null);
  if (mine !== version || tab !== 'songs') return;
  if (!res) { pages.delete(n); songsError = 'Could not reach the server.'; return draw(); }
  pages.set(n, res.rows);
  if (n === 0) { setCount(res.total, res.grand); if (!res.grand) songsError = 'No songs yet. Track lists are still being fetched; this fills in as they arrive.'; }
  draw();
}
const rowAt = i => { if (tab !== 'songs') return list[i]; const pg = pages.get(Math.floor(i / PAGE)); if (pg === undefined) loadPage(Math.floor(i / PAGE)); return pg ? pg[i % PAGE] : null; };

// Only the rows on screen exist in the page, so this stays fast with hundreds of thousands of rows.
function draw() {
  const v = V(), sheet = $('sheet'), first = Math.max(0, Math.floor(sheet.scrollTop / ROW) - 8), last = Math.min(count, first + Math.ceil(sheet.clientHeight / ROW) + 16);
  let html = '';
  for (let i = first; i < last; i++) { const a = rowAt(i);
    if (!a) { html += '<div class="row wait" style="top:' + i * ROW + 'px"><div>…</div></div>'; continue; }
    html += '<div class="row' + (a.id === selected ? ' sel' : '') + '" data-i="' + i + '" style="top:' + i * ROW + 'px">' +
      v.cols.map(c => '<div' + (c[2] ? ' class="num"' : '') + ' title="' + esc(a[c[0]]) + '">' + esc(a[c[0]]) + '</div>').join('') + '</div>'; }
  $('body').innerHTML = html || '<div class="empty">' + esc(tab === 'songs' && songsError ? songsError : tab === 'songs' && !pages.get(0) ? 'Loading…' : 'Nothing matches these filters.') + '</div>';
}
const mmss = ms => ms == null ? '' : Math.floor(ms / 60000) + ':' + String(Math.floor(ms / 1000) % 60).padStart(2, '0');
// Auto-play: remembered between visits. Off = nothing plays until the player's own play button is pressed.
const AUTO = $('auto');
try { AUTO.checked = localStorage.getItem('autoplay') === '1'; } catch (e) {}
AUTO.onchange = () => { try { localStorage.setItem('autoplay', AUTO.checked ? '1' : '0'); } catch (e) {} if (!AUTO.checked) { const p = $('player'); if (p) p.pause(); } };
function autoplay() { const p = $('player'); if (p && AUTO.checked) p.play().catch(() => {}); }
// With auto-play on, a song is picked at random (from an artist or an album) and its preview plays in the panel.
function playRandom(query, id) {
  if (!LIVE || !AUTO.checked || !$('np')) return;
  $('np').innerHTML = '<div class="by">Finding a song to play…</div>';
  fetch('/api/random-song?' + query).then(r => r.json()).then(j => {
    if (selected !== id || !$('np')) return;
    $('np').innerHTML = j.url ? '<div class="by">Playing: ' + esc(j.title) + ' — ' + esc(j.album) + '</div><audio id="player" controls preload="none" src="' + esc(j.url) + '"></audio>'
      : '<div class="by">No preview found</div>';
    autoplay();
  }).catch(() => { if (selected === id && $('np')) $('np').innerHTML = ''; });
}
function showArtist(a) {
  selected = a.id; document.body.classList.add('open');
  const albums = [...a.albums].sort((x, y) => (y.pop ?? -1) - (x.pop ?? -1));
  $('panel').innerHTML = '<button id="close" aria-label="Close">×</button><h2 style="margin-top:0">' + esc(a.artist) + '</h2><dl>' +
    '<dt>Popularity</dt><dd>' + esc(a.pop ?? '') + '</dd><dt>Genres</dt><dd>' + esc(a.genres) + '</dd><dt>Location</dt><dd>' + esc(a.location) + '</dd><dt>Albums</dt><dd>' + albums.length + '</dd></dl><div id="np"></div>' +
    albums.map(x => '<div style="padding:3px 0"><a href="#" data-album="' + x.id + '">' + esc(x.album) + '</a> <span style="color:var(--mute)">' + esc(x.year ?? '') + '</span></div>').join('');
  $('close').onclick = hide;
  $('panel').onclick = e => { const id = e.target.dataset && e.target.dataset.album; if (!id) return; e.preventDefault(); $('panel').onclick = null;
    $('q').value = a.artist; $('g').value = ''; $('p').value = 0; setTab('albums'); show(byId.get(id)); };
  draw();
  playRandom('artist=' + encodeURIComponent(a.artist), a.id);
}
function show(a) {
  if (!a) return;
  if (tab === 'artists') return showArtist(a);
  const album = tab === 'albums' ? a : byId.get(a.albumId), albumId = tab === 'albums' ? a.id : a.albumId, id = a.id;
  selected = id; document.body.classList.add('open');
  const row = (k, v) => v == null || v === '' ? '' : '<dt>' + k + '</dt><dd>' + esc(v) + '</dd>';
  const img = '<img alt="Cover of ' + esc(a.album) + '" src="' + esc(LIVE ? '/cover/' + albumId : (album && album.url) || '') + '">';
  const artRow = (label, cur) => '<dt>' + label + '</dt><dd id="artfile">' + esc(cur || (LIVE ? 'saving…' : 'not saved (open through the server to save covers)')) + '</dd>';
  $('panel').innerHTML = '<button id="close" aria-label="Close">×</button>' + img + (tab === 'albums'
    ? '<h2>' + esc(a.album) + '</h2><div class="by">' + esc(a.artist) + '</div><div id="np"></div><dl>' +
      row('Released', a.date) + row('Popularity', a.pop) + row('Genre', a.genre) + row('Subgenre', a.subgenre) + row('Type', a.type) + row('Tracks', a.tracks) + row('Songs in list', a.songs) + row('Label', a.label) +
      row('Artist popularity', a.artistPop) + row('Artist genres', a.artistGenres) + row('Album ID', a.id) + artRow('Art file', a.art) +
      '</dl><a href="https://open.spotify.com/album/' + a.id + '" target="_blank" rel="noopener">Open on Spotify</a>'
    : '<h2>' + esc(a.title) + '</h2><div class="by">' + esc(a.artist) + ' — ' + esc(a.album) + '</div>' + (LIVE ? '<audio id="player" controls preload="none" src="' + esc(a.preview || '/' + a.filename) + '"></audio>' : '') + '<dl>' +
      row('Track', a.track) + row('Year', a.year) + row('Length', a.length == null ? '' : a.length.toLocaleString() + ' ms (' + mmss(a.length) + ')') + row('Popularity', a.pop) + row('Tag 1 (Genre)', a.genre) + row('Tag 2 (Subgenre)', a.subgenre) +
      row('Last Modified', a.modified) + row('Filename', a.filename) + artRow('Cover', a.cover) + '<dt>preview_url</dt><dd id="prevurl">' + esc(a.preview || (LIVE ? 'looking up…' : 'not looked up (open through the server)')) + '</dd>' + row('Song ID', a.id) +
      '</dl><a href="https://open.spotify.com/track/' + a.id + '" target="_blank" rel="noopener">Open on Spotify</a>');
  $('close').onclick = hide; draw();
  if (tab === 'songs' && a.preview) autoplay();
  if (tab === 'albums') playRandom('album=' + a.id, id);
  // Selecting a song looks its preview up once; the address is stored and the player switches to it.
  if (LIVE && tab === 'songs' && !a.preview) fetch('/preview/' + id).then(r => r.json()).then(j => {
    if (j.url) { a.preview = j.url; draw(); }
    if (selected !== id) return;
    $('prevurl').textContent = j.url || 'no preview available';
    if (j.url) { $('player').src = j.url; autoplay(); }
  }).catch(() => { if (selected === id) $('prevurl').textContent = 'lookup failed'; });
  const el = $('panel').querySelector('img');
  if (LIVE) el.onload = async () => {
    const info = await fetch('/cover-info/' + albumId).then(r => r.json()).catch(() => null);
    if (!info || !info.file) return;
    if (album) album.art = info.file;
    // Every loaded song of this album now has its Cover field filled in.
    for (const pg of pages.values()) for (const s of pg || []) if (s.albumId === albumId) s.cover = info.file;
    if (selected === id) $('artfile').textContent = info.file;
    draw();
  };
  el.onerror = () => { const f = $('artfile'); if (f && selected === id) f.textContent = 'no cover available'; };
}
function hide() { selected = null; document.body.classList.remove('open'); draw(); }
function setTab(t) {
  tab = t; hide();
  for (const b of $('tabs').children) b.classList.toggle('on', b.dataset.tab === t);
  document.documentElement.style.setProperty('--cols', V().grid); document.documentElement.style.setProperty('--minw', V().minw);
  $('qlabel').textContent = V().qlabel; $('q').placeholder = 'Any ' + V().qlabel.toLowerCase();
  try { localStorage.setItem('tab', t); } catch (e) {}
  apply();
}
let typing = null;
const changed = () => { if (tab !== 'songs') return apply(); $('pv').textContent = $('p').value; clearTimeout(typing); typing = setTimeout(apply, 250); };
$('tabs').onclick = e => { const t = e.target.dataset.tab; if (t && t !== tab) setTab(t); };
$('body').onclick = e => { const r = e.target.closest('.row[data-i]'); if (r) show(rowAt(+r.dataset.i)); };
$('head').onclick = e => { const k = e.target.dataset.k, v = V(); if (!k) return; if (k === v.sortKey) v.dir = -v.dir; else { v.sortKey = k; v.dir = v.cols.find(c => c[0] === k)[2] ? -1 : 1; } apply(); };
$('sheet').onscroll = draw; window.onresize = draw;
for (const id of ['q', 'g', 'p']) $(id).oninput = changed;
document.onkeydown = e => { if (e.key === 'Escape') hide(); };
let startTab = 'albums'; try { if (VIEWS[localStorage.getItem('tab')]) startTab = localStorage.getItem('tab'); } catch (e) {}
setTab(startTab);
// Status bar: what the scripts are doing right now, polled from the local server.
if (LIVE) {
  const F = $('status'); F.classList.add('on'); $('reload').onclick = () => location.reload();
  const ago = ms => { const s = Math.round(ms / 1000); return s < 60 ? s + 's' : s < 3600 ? Math.floor(s / 60) + 'm ' + (s % 60) + 's' : Math.floor(s / 3600) + 'h ' + Math.floor(s % 3600 / 60) + 'm'; };
  let wasRunning = false;
  async function poll() {
    const st = await fetch('/status').then(r => r.json()).catch(() => null);
    if (!st) { F.className = 'on'; $('stext').textContent = 'Server not reachable'; $('sright').textContent = ''; return; }
    const j = st.job, running = j && j.state === 'running';
    F.className = 'on' + (running ? ' run' : '') + (running && !j.total ? ' busy' : '');
    if (running) {
      const pct = j.total ? Math.min(100, j.done / j.total * 100) : null;
      $('stext').textContent = j.job + ' — ' + j.step + (j.total && !j.step.includes('/') ? ' ' + j.done.toLocaleString() + ' / ' + j.total.toLocaleString() : '') + (pct != null ? ' (' + Math.floor(pct) + '%)' : '');
      $('sfill').style.width = pct != null ? pct + '%' : '';
      wasRunning = true;
    } else {
      $('stext').textContent = j && j.state === 'stopped' ? j.job + ' stopped during: ' + j.step : j && j.state === 'done' ? j.job + ' finished ' + ago(Date.now() - j.updated) + ' ago' : 'Idle';
    }
    $('reload').style.display = !running && (wasRunning || (j && j.state === 'done' && j.updated > st.built)) && st.albums !== DATA.length ? 'inline-block' : 'none';
    $('sright').textContent = (running && j.started ? 'running ' + ago(Date.now() - j.started) + ' · ' : '') + st.albums.toLocaleString() + ' albums · ' + st.songs.toLocaleString() + ' songs · ' + st.covers.toLocaleString() + ' covers saved';
  }
  poll(); setInterval(poll, 2000);
}
</script></body></html>
`;
}

if (JOB) status('Starting');
if (INPUT) {
  loadSongs();
  await lookupSongs();
  trimToAlbumLimit();
} else log('no CSV given: working from ' + DB_FILE);
if ((INPUT || flag('cleanup')) && !flag('no-cleanup')) await cleanup();
if (flag('art')) await downloadArt();
if (flag('tracks')) await fetchTracks();
if (!flag('no-export')) exportCsv();
if (JOB) status('Finished', null, null, 'done');
if (flag('serve')) serve(); else db.close();
