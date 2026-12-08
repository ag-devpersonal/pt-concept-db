#!/usr/bin/env node
// PonyScrape 5000 — collects Spotify album IDs from the public web, then pulls
// track metadata for them from https://metadata.aun.rest.
//
//   node ponyscrape.mjs run    --target 100     both phases at once (default command)
//   node ponyscrape.mjs ids    --target 100     phase 1 only: find album IDs
//   node ponyscrape.mjs meta                    phase 2 only: fetch metadata for pending IDs
//   node ponyscrape.mjs export                  write tracks.csv
//   node ponyscrape.mjs stats                   show counts
//
// Options: --db <file>  --sources wikidata,wayback,ddg,bing  --max-minutes <n>  --out <csv>
// No dependencies: needs Node 22.5+ (built-in fetch and node:sqlite). Safe to Ctrl+C and re-run.

import { DatabaseSync } from 'node:sqlite';
import { writeFileSync } from 'node:fs';

const API = 'https://metadata.aun.rest';
const BATCH_SIZE = 400;        // API maximum per /batch/lookup call
const TRACK_CONCURRENCY = 8;   // parallel /lookup/album/{id}/tracks calls (API allows 100 req/s)
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36';

// ---------- args ----------
const argv = process.argv.slice(2);
const command = argv[0] && !argv[0].startsWith('--') ? argv.shift() : 'run';
const opt = (name, fallback) => {
  const i = argv.indexOf(`--${name}`);
  return i >= 0 && argv[i + 1] !== undefined ? argv[i + 1] : fallback;
};
const TARGET = Number(opt('target', 100));
const DB_FILE = opt('db', 'ponyscrape.db');
const SOURCES = opt('sources', 'wikidata,wayback,ddg').split(',').map(s => s.trim()).filter(Boolean);
const MAX_MINUTES = Number(opt('max-minutes', 0));
const OUT = opt('out', 'tracks.csv');
const deadline = MAX_MINUTES > 0 ? Date.now() + MAX_MINUTES * 60_000 : Infinity;

// ---------- database ----------
const db = new DatabaseSync(DB_FILE);
db.exec(`
  PRAGMA journal_mode = WAL;
  CREATE TABLE IF NOT EXISTS albums (
    album_id      TEXT PRIMARY KEY,
    status        TEXT NOT NULL DEFAULT 'pending',  -- pending | done | missing
    source        TEXT,
    source_query  TEXT,
    found_at      TEXT NOT NULL DEFAULT (datetime('now')),
    fetched_at    TEXT,
    name          TEXT,
    album_type    TEXT,
    label         TEXT,
    release_date  TEXT,
    upc           TEXT,
    total_tracks  INTEGER,
    album_artists TEXT,
    copyright     TEXT,
    image_url     TEXT
  );
  CREATE INDEX IF NOT EXISTS albums_status ON albums(status);
  CREATE TABLE IF NOT EXISTS tracks (
    track_number      INTEGER,
    song              TEXT,
    artist            TEXT,
    album             TEXT,
    popularity        INTEGER,
    album_id          TEXT NOT NULL REFERENCES albums(album_id),
    song_id           TEXT PRIMARY KEY,
    artist_popularity INTEGER,
    artists           TEXT,
    disc_number       INTEGER,
    duration_ms       INTEGER,
    explicit          INTEGER,
    isrc              TEXT,
    artist_id         TEXT,
    artist_followers  INTEGER,
    artist_genres     TEXT,
    artist_ids        TEXT,
    languages         TEXT,
    version_title     TEXT
  );
  CREATE INDEX IF NOT EXISTS tracks_album ON tracks(album_id);
  CREATE TABLE IF NOT EXISTS queries (
    source  TEXT NOT NULL,
    query   TEXT NOT NULL,
    pages   INTEGER NOT NULL DEFAULT 0,
    found   INTEGER NOT NULL DEFAULT 0,
    new_ids INTEGER NOT NULL DEFAULT 0,
    ran_at  TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (source, query)
  );
`);

const q = {
  insertAlbum: db.prepare('INSERT OR IGNORE INTO albums (album_id, source, source_query) VALUES (?, ?, ?)'),
  usable: db.prepare("SELECT COUNT(*) AS n FROM albums WHERE status != 'missing'"),
  pending: db.prepare("SELECT album_id FROM albums WHERE status = 'pending' ORDER BY found_at LIMIT ?"),
  setMissing: db.prepare("UPDATE albums SET status = 'missing', fetched_at = datetime('now') WHERE album_id = ?"),
  setDone: db.prepare(`UPDATE albums SET status = 'done', fetched_at = datetime('now'), name = ?, album_type = ?,
    label = ?, release_date = ?, upc = ?, total_tracks = ?, album_artists = ?, copyright = ?, image_url = ? WHERE album_id = ?`),
  insertTrack: db.prepare(`INSERT OR REPLACE INTO tracks (track_number, song, artist, album, popularity, album_id, song_id,
    artist_popularity, artists, disc_number, duration_ms, explicit, isrc, artist_id, artist_followers, artist_genres,
    artist_ids, languages, version_title) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`),
  queryDone: db.prepare('SELECT 1 FROM queries WHERE source = ? AND query = ?'),
  saveQuery: db.prepare('INSERT OR REPLACE INTO queries (source, query, pages, found, new_ids) VALUES (?, ?, ?, ?, ?)'),
  topArtists: db.prepare(`SELECT artist FROM tracks WHERE artist IS NOT NULL GROUP BY artist
    ORDER BY MAX(artist_popularity) DESC LIMIT 5000`),
};

const usableCount = () => q.usable.get().n;
const sleep = ms => new Promise(r => setTimeout(r, ms));
const jitter = (min, max) => min + Math.random() * (max - min);
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const expired = () => Date.now() > deadline;

// ---------- phase 1: ID retrieval ----------
const ALBUM_RE = /open\.spotify\.com\/(?:intl-[a-z-]+\/)?album\/([A-Za-z0-9]{22})(?![A-Za-z0-9])/g;

function extractIds(text) {
  let t = text.replace(/%2F/gi, '/').replace(/%3A/gi, ':').replace(/\\\//g, '/');
  // Bing wraps result links as base64: ...&u=a1<base64url>&...
  for (const m of text.matchAll(/[?&;]u=a1([A-Za-z0-9_-]{20,})/g)) {
    try { t += '\n' + Buffer.from(m[1], 'base64url').toString('utf8'); } catch {}
  }
  return [...new Set([...t.matchAll(ALBUM_RE)].map(m => m[1]))];
}

/** Store IDs, skipping ones already in the database. Returns how many were new. */
function storeIds(ids, source, query) {
  let added = 0;
  for (const id of ids) {
    if (usableCount() >= TARGET) break;
    added += q.insertAlbum.run(id, source, query).changes;
  }
  return added;
}

async function get(url, init = {}, timeout = 45_000) {
  const res = await fetch(url, {
    ...init,
    headers: { 'user-agent': UA, 'accept-language': 'en-US,en;q=0.9', accept: 'text/html,*/*', ...init.headers },
    signal: AbortSignal.timeout(timeout),
  });
  return { status: res.status, text: await res.text() };
}

class Blocked extends Error {}

// Each source: search(query) is an async generator yielding one page of IDs at a time.
const sources = {
  ddg: {
    delay: [2500, 5000],
    async *search(query) {
      let body = null;
      for (let page = 0; page < 8; page++) {
        const r = body
          ? await get('https://html.duckduckgo.com/html/', { method: 'POST', body,
              headers: { 'content-type': 'application/x-www-form-urlencoded', referer: 'https://html.duckduckgo.com/' } })
          : await get('https://html.duckduckgo.com/html/?q=' + encodeURIComponent(query));
        if (r.status !== 200 || /anomaly-modal|challenge-form/.test(r.text)) throw new Blocked(`ddg HTTP ${r.status}`);
        yield extractIds(r.text);
        const next = r.text.split('<form').find(f => /value="Next"/.test(f));
        if (!next) return;
        body = new URLSearchParams([...next.matchAll(/name="([^"]+)"\s+value="([^"]*)"/g)].map(m => [m[1], m[2]]));
        await sleep(jitter(...this.delay));
      }
    },
  },
  bing: {
    delay: [2500, 5000],
    async *search(query) {
      for (let page = 0; page < 5; page++) {
        const r = await get(`https://www.bing.com/search?q=${encodeURIComponent(query)}&count=30&first=${page * 10 + 1}`);
        if (r.status !== 200) throw new Blocked(`bing HTTP ${r.status}`);
        const ids = extractIds(r.text);
        yield ids;
        if (!ids.length) return;
        await sleep(jitter(...this.delay));
      }
    },
  },
  // Wikidata's "Spotify album ID" property: ~42k notable albums in one request. Ordered by how many
  // Wikipedia language editions cover the album, so the most famous ones come first.
  wikidata: {
    delay: [1000, 2000],
    selfQueried: true,
    *queries() { yield 'wikidata:P2205'; },
    async *search() {
      const sparql = 'SELECT ?id ?sl WHERE { ?item wdt:P2205 ?id ; wikibase:sitelinks ?sl }';
      const r = await get('https://query.wikidata.org/sparql?query=' + encodeURIComponent(sparql),
        { headers: { accept: 'text/csv', 'user-agent': 'album-metadata-script/1.0' } });
      if (r.status !== 200) throw new Blocked(`wikidata HTTP ${r.status}`);
      const rows = r.text.split(/\r?\n/).slice(1).map(l => l.split(','))
        .filter(c => /^[A-Za-z0-9]{22}$/.test(c[0])).sort((a, b) => b[1] - a[1]);
      const ids = [...new Set(rows.map(c => c[0]))];
      for (let i = 0; i < ids.length; i += 500) yield ids.slice(i, i + 500);
    },
  },
  // Wayback Machine's index of every archived open.spotify.com/album/* URL. Not a search engine,
  // but returns thousands of IDs per request, which is what makes 250k realistic.
  wayback: {
    delay: [4000, 7000],
    selfQueried: true,
    *queries() {
      const chars = '0123456789abcdefghijklmnopqrstuvwxyz';
      const prefixes = [...chars].flatMap(a => [...chars].map(b => a + b));
      for (let i = prefixes.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [prefixes[i], prefixes[j]] = [prefixes[j], prefixes[i]];
      }
      yield* prefixes;
    },
    async *search(prefix) {
      const r = await get(`https://web.archive.org/cdx/search/cdx?url=open.spotify.com/album/${prefix}*` +
        '&fl=original&collapse=urlkey&filter=statuscode:200&limit=5000', {}, 180_000);
      if (r.status !== 200 || r.text.includes('<html')) throw new Blocked(`wayback HTTP ${r.status}`);
      yield extractIds(r.text);
    },
  },
};

const SEED_TERMS = [
  'album', 'greatest hits', 'deluxe edition', 'remastered', 'best of', 'live', 'soundtrack', 'debut album',
  'pop', 'rock', 'hip hop', 'rap', 'r&b', 'country', 'jazz', 'classical', 'electronic', 'dance', 'house', 'techno',
  'metal', 'punk', 'indie', 'alternative', 'folk', 'blues', 'soul', 'funk', 'reggae', 'latin', 'reggaeton', 'k-pop',
  'j-pop', 'afrobeats', 'gospel', 'ambient', 'disco', 'grunge', 'emo', 'trap', 'drill', 'edm', 'dubstep', 'lo-fi',
  'singer-songwriter', 'hard rock', 'classic rock', 'new wave', 'synthpop', 'shoegaze', 'bossa nova', 'salsa',
  'bachata', 'corridos', 'bollywood', 'christmas', 'musical cast recording', 'film score', 'video game soundtrack',
  'album of the year', 'grammy', 'billboard 200', 'number one album', 'platinum album', 'best albums of all time',
  'rolling stone 500 greatest albums', 'pitchfork best new music', 'classic album', 'anniversary edition',
  ...Array.from({ length: 67 }, (_, i) => `${1960 + i} album`),
  ...['1950s', '1960s', '1970s', '1980s', '1990s', '2000s', '2010s', '2020s'].map(d => `best ${d} albums`),
];

function* termStream() {
  yield* SEED_TERMS;
  // Snowball: once seeds run out, search for the artists already collected, most popular first.
  const seen = new Set();
  for (;;) {
    const fresh = q.topArtists.all().map(r => r.artist).filter(a => !seen.has(a));
    if (!fresh.length) return;
    for (const a of fresh) { seen.add(a); yield `"${a}"`; }
  }
}

async function runSource(name) {
  const src = sources[name];
  if (!src) return log(`unknown source "${name}" — skipping`);
  const terms = src.selfQueried ? src.queries() : termStream();
  let backoff = 60_000, strikes = 0;
  for (const term of terms) {
    if (usableCount() >= TARGET || expired()) return;
    const query = src.selfQueried ? term : `site:open.spotify.com/album ${term}`;
    if (q.queryDone.get(name, query)) continue;
    let pages = 0, found = 0, added = 0;
    try {
      for await (const ids of src.search(query)) {
        pages++; found += ids.length; added += storeIds(ids, name, query);
        if (usableCount() >= TARGET) break;
      }
      // Only mark a query finished if it ran to the end, so a bigger --target later can resume it.
      if (usableCount() < TARGET) q.saveQuery.run(name, query, pages, found, added);
      log(`[ids:${name}] ${query} → ${found} links, ${added} new (${usableCount()}/${TARGET})`);
      backoff = 60_000; strikes = 0;
    } catch (e) {
      if (added) log(`[ids:${name}] ${query} → ${added} new before error (${usableCount()}/${TARGET})`);
      if (++strikes >= 6) return log(`[ids:${name}] giving up after ${strikes} consecutive failures (${e.message})`);
      log(`[ids:${name}] ${e instanceof Blocked ? 'blocked' : 'error'}: ${e.message} — pausing ${Math.round(backoff / 1000)}s`);
      const wake = Math.min(Date.now() + backoff, deadline);
      while (Date.now() < wake && usableCount() < TARGET) await sleep(1000);
      backoff = Math.min(backoff * 2, 15 * 60_000);
      continue;
    }
    await sleep(jitter(...src.delay));
  }
  log(`[ids:${name}] out of queries`);
}

async function phase1() {
  log(`[ids] looking for ${TARGET} unique album IDs via ${SOURCES.join(', ')} (have ${usableCount()})`);
  await Promise.all(SOURCES.map(runSource));
  log(`[ids] finished with ${usableCount()} usable IDs`);
}

// ---------- phase 2: metadata retrieval ----------
async function api(path, init) {
  for (let attempt = 0; ; attempt++) {
    try {
      const res = await fetch(API + path, { ...init, signal: AbortSignal.timeout(60_000) });
      if (res.status === 404) return null;
      if (res.ok) return await res.json();
      if (attempt >= 5 || (res.status < 500 && res.status !== 429)) throw new Error(`${path} → HTTP ${res.status}`);
    } catch (e) {
      if (attempt >= 5) throw e;
    }
    await sleep(1000 * 2 ** attempt);
  }
}

const join = arr => (arr ?? []).filter(Boolean).join(', ');

function saveAlbum(album, tracks) {
  db.exec('BEGIN');
  try {
    for (const t of tracks) {
      const a = t.artists ?? [], lead = a[0] ?? {};
      q.insertTrack.run(t.track_number ?? null, t.name ?? null, lead.name ?? null, album.name ?? null,
        t.popularity ?? null, album.id, t.id, lead.popularity ?? null, join(a.map(x => x.name)),
        t.disc_number ?? null, t.duration_ms ?? null, t.explicit == null ? null : +t.explicit, t.isrc ?? null,
        lead.id ?? null, lead.followers ?? null, join(lead.genres), join(a.map(x => x.id)),
        join(t.languages), t.version_title ?? null);
    }
    q.setDone.run(album.name ?? null, album.type ?? null, album.label ?? null, album.release_date ?? null,
      album.upc ?? null, album.total_tracks ?? tracks.length, join((album.artists ?? []).map(x => x.name)),
      album.copyright ?? album.copyright_p ?? null, album.images?.[0]?.url ?? null, album.id);
    db.exec('COMMIT');
  } catch (e) { db.exec('ROLLBACK'); throw e; }
}

async function fetchBatch(ids) {
  const res = await api('/batch/lookup', {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ albums: ids }),
  });
  const albums = res?.albums ?? {};
  let done = 0, missing = 0, failed = 0, trackCount = 0;
  const queue = [...ids];
  await Promise.all(Array.from({ length: TRACK_CONCURRENCY }, async () => {
    for (let id; (id = queue.shift()); ) {
      try {
        const tracks = albums[id] ? await api(`/lookup/album/${id}/tracks`) : null;
        if (!tracks?.length) { q.setMissing.run(id); missing++; continue; }
        saveAlbum({ ...albums[id], id }, tracks);
        done++; trackCount += tracks.length;
      } catch (e) { failed++; log(`[meta] ${id} failed, will retry next run: ${e.message}`); }
    }
  }));
  log(`[meta] batch of ${ids.length}: ${done} albums / ${trackCount} tracks saved, ${missing} not in API` +
    (failed ? `, ${failed} failed` : ''));
  return failed;
}

/** Drains pending IDs. While phase 1 is still running, keeps polling for new ones. */
async function phase2(idsStillComing = () => false) {
  for (;;) {
    const coming = idsStillComing();
    const ids = q.pending.all(BATCH_SIZE).map(r => r.album_id);
    // While IDs are still arriving, wait for a decent-sized batch instead of firing one request per ID.
    if (ids.length >= (coming ? 25 : 1)) {
      const failed = await fetchBatch(ids);
      if (failed === ids.length) { log('[meta] whole batch failed — stopping'); return; }
    } else if (!coming) return;
    else await sleep(2000);
  }
}

// ---------- export / stats ----------
function exportCsv() {
  const rows = db.prepare(`
    SELECT t.track_number AS "Track Number", t.song AS "Song", t.artist AS "Artist", t.album AS "Album",
      t.popularity AS "Popularity", t.album_id AS "Album ID", t.song_id AS "Song ID",
      t.artist_popularity AS "Artist Popularity", t.artists AS "Artists",
      t.disc_number AS "Disc Number", t.duration_ms AS "Duration (ms)", t.explicit AS "Explicit", t.isrc AS "ISRC",
      a.album_type AS "Album Type", a.release_date AS "Release Date", a.label AS "Label", a.upc AS "UPC",
      a.total_tracks AS "Album Tracks", t.artist_id AS "Artist ID", t.artist_followers AS "Artist Followers",
      t.artist_genres AS "Artist Genres", t.artist_ids AS "Artist IDs", t.languages AS "Languages",
      t.version_title AS "Version"
    FROM tracks t JOIN albums a USING (album_id)
    ORDER BY a.found_at, t.album_id, t.disc_number, t.track_number`).all();
  if (!rows.length) return log('nothing to export yet');
  const cell = v => v == null ? '' : /[",\r\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v);
  const lines = [Object.keys(rows[0]).join(','), ...rows.map(r => Object.values(r).map(cell).join(','))];
  writeFileSync(OUT, '﻿' + lines.join('\r\n') + '\r\n');
  log(`exported ${rows.length} tracks to ${OUT}`);
}

function stats() {
  const by = Object.fromEntries(db.prepare('SELECT status, COUNT(*) n FROM albums GROUP BY status').all().map(r => [r.status, r.n]));
  const t = db.prepare('SELECT COUNT(*) n, COUNT(DISTINCT artist_id) a FROM tracks').get();
  log(`albums: ${by.done ?? 0} done, ${by.pending ?? 0} pending, ${by.missing ?? 0} not in API | ` +
    `tracks: ${t.n} | lead artists: ${t.a}`);
  for (const r of db.prepare('SELECT source, COUNT(*) n FROM albums GROUP BY source').all()) log(`  from ${r.source}: ${r.n} IDs`);
}

// ---------- main ----------
if (command === 'run') {
  let finding = true;
  await Promise.all([phase1().finally(() => { finding = false; }), phase2(() => finding)]);
  stats(); exportCsv();
} else if (command === 'ids') { await phase1(); stats(); }
else if (command === 'meta') { await phase2(); stats(); }
else if (command === 'export') exportCsv();
else if (command === 'stats') stats();
else { console.error(`unknown command "${command}" — use run | ids | meta | export | stats`); process.exitCode = 1; }
db.close();
