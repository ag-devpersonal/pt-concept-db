#!/usr/bin/env node
// Adds albums from a CSV that has artist / album names but no Spotify IDs (the older Ponytail database)
// to albums.db, by finding each album's Spotify ID and cover.
//
//   node add-albums.mjs "Ponytail work_dB.csv"            match everything and add it to albums.db
//   node add-albums.mjs "Ponytail work_dB.csv" --dry 40   try 40 evenly spaced albums, write nothing
//
// How an album is found (the metadata API can't search by album, and its track search times out):
//   1. Deezer's public search finds the album by artist + title and gives its tracks' recording codes (ISRCs)
//   2. metadata.aun.rest looks those codes up and returns the Spotify albums containing the same recordings
//   3. the Spotify album whose artist and title match best is kept, with its tracks and cover URL
// Afterwards run:  node albums.mjs --cleanup    (drops duplicates, rewrites albums.csv / albums.html)
// Unmatched albums are listed in unmatched.csv. Re-running skips albums already tried.

import { DatabaseSync } from 'node:sqlite';
import { readFileSync, writeFileSync } from 'node:fs';

const argv = process.argv.slice(2);
const opt = (name, fallback) => { const i = argv.indexOf(`--${name}`); return i >= 0 ? argv[i + 1] : fallback; };
const INPUT = argv.find((a, i) => !a.startsWith('--') && !['dry', 'db'].includes(argv[i - 1]?.slice(2)));
const DRY = Number(opt('dry', 0));
const DB_FILE = opt('db', 'albums.db');
if (!INPUT) { console.error('usage: node add-albums.mjs <csv> [--dry n]'); process.exit(1); }

const API = 'https://metadata.aun.rest';
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const JOB = DRY ? null : 'Adding ' + INPUT.split(/[\\/]/).pop();
// Progress of the running job, written to status.json so the browser's status bar can show it.
const jobStarted = Date.now(); let statusAt = 0;
function status(step, done = null, total = null, state = 'running') {
  if (!JOB) return;
  if (state === 'running' && Date.now() - statusAt < 700) return;
  statusAt = Date.now();
  try { writeFileSync('status.json', JSON.stringify({ pid: process.pid, job: JOB, step, done, total, state, started: jobStarted, updated: Date.now() })); } catch {}
}
const sleep = ms => new Promise(r => setTimeout(r, ms));

async function getJson(url, init) {
  for (let attempt = 0; ; attempt++) {
    try {
      const res = await fetch(url, { ...init, signal: AbortSignal.timeout(90_000) });
      if (res.status === 404) return null;
      if (res.ok) {
        const data = await res.json();
        if (data?.error?.code === 4 && attempt < 5) { await sleep(2000); continue; }   // Deezer "quota exceeded"
        return data;
      }
      if (attempt >= 4 || (res.status < 500 && res.status !== 429)) throw new Error(`HTTP ${res.status}`);
    } catch (e) { if (attempt >= 4) throw e; }
    await sleep(1000 * 2 ** attempt);
  }
}

// ---------- read the CSV (semicolon or comma separated) ----------
const text = readFileSync(INPUT, 'utf8').replace(/^﻿/, '');
const lines = text.split(/\r?\n/).filter(Boolean);
const sep = (lines[0].match(/;/g) ?? []).length > (lines[0].match(/,/g) ?? []).length ? ';' : ',';
const header = lines[0].split(sep).map(h => h.trim().toLowerCase());
const col = re => header.findIndex(h => re.test(h));
const C = { artist: col(/^artist/), album: col(/^album/), title: col(/^(title|song|track name)/), genre: col(/genre/), year: col(/^year/) };
if (C.artist < 0 || C.album < 0) throw new Error(`need Artist and Album columns; found: ${header.join(', ')}`);
const wanted = new Map();
for (const line of lines.slice(1)) {
  const r = line.split(sep), artist = r[C.artist]?.trim(), album = r[C.album]?.trim();
  if (!artist || !album) continue;
  const key = `${artist}\u001f${album}`.toLowerCase();
  if (!wanted.has(key)) wanted.set(key, { artist, album, genre: r[C.genre]?.trim() || null, year: r[C.year]?.trim() || null, titles: [] });
  if (C.title >= 0 && r[C.title]) wanted.get(key).titles.push(r[C.title].trim());
}
let todo = [...wanted.values()];
log(`[csv] ${lines.length - 1} rows → ${todo.length} unique albums`);

// ---------- matching ----------
// The old database has accented letters already lost ("Bj�rk"): '~' stands in for each lost character.
const norm = s => (s ?? '').replace(/�/g, '~').normalize('NFKD').replace(/[̀-ͯ]/g, '').toLowerCase()
  .replace(/\s*[\(\[][^\)\]]*[\)\]]/g, ' ')                      // (Deluxe Edition), [Remastered] …
  .replace(/\s+-\s+.*(remaster|edition|version|deluxe|mono|stereo|anniversary).*$/, ' ')
  .replace(/&/g, ' and ').replace(/[^a-z0-9~ ]/g, ' ').replace(/\b(the|a|an)\b/g, ' ').replace(/\s+/g, ' ').trim();
// Titles in the old database are sometimes cut short ("Sings The George & Ira Gersh.."), so a prefix counts.
const wild = (a, b) => { const [p, o] = a.includes('~') ? [a, b] : [b, a]; return new RegExp('^' + p.replace(/~/g, '.{0,2}')).test(o); };
const similar = (a, b) => { a = norm(a); b = norm(b); if ((a + b).includes('~')) return !!a && !!b && wild(a, b); return !!a && !!b && (a === b || (Math.min(a.length, b.length) >= 4 && (a.startsWith(b) || b.startsWith(a)))); };
const sameArtist = (a, b) => { a = norm(a); b = norm(b); if ((a + b).includes('~')) return !!a && !!b && wild(a, b); return !!a && !!b && (a === b || a.includes(b) || b.includes(a)); };

async function findOnDeezer(w) {
  const album = w.album.replace(/\.{2,}$/, '');
  // Words with a lost character can't be searched for, so they're left out of the query and checked afterwards.
  const words = s => s.split(/\s+/).filter(x => !x.includes('�')).join(' ');
  const qa = words(w.artist), qb = words(album);
  for (const query of [[qa && `artist:"${qa}"`, qb && `album:"${qb}"`].filter(Boolean).join(' '), `${qa} ${qb}`.trim()]) {
    if (!query) continue;
    const res = await getJson('https://api.deezer.com/search/album?limit=15&q=' + encodeURIComponent(query));
    const hits = (res?.data ?? []).filter(d => sameArtist(d.artist?.name, w.artist) && similar(d.title, album));
    hits.sort((a, b) => (norm(b.title) === norm(album)) - (norm(a.title) === norm(album)) || (b.record_type === 'album') - (a.record_type === 'album'));
    if (hits[0]) return hits[0];
  }
  return null;
}

async function match(w) {
  const dz = await findOnDeezer(w);
  if (!dz) return { status: 'not found', note: 'no matching album on Deezer' };
  const dzTracks = (await getJson(`https://api.deezer.com/album/${dz.id}/tracks?limit=100`))?.data ?? [];
  const isrcs = [...new Set(dzTracks.map(t => t.isrc).filter(Boolean))].slice(0, 4);
  if (!isrcs.length) return { status: 'not found', note: 'Deezer album has no recording codes' };
  const found = (await getJson(`${API}/batch/lookup`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ isrcs }) }))?.isrcs ?? {};
  // Score each Spotify album that contains one of those recordings.
  const albums = new Map();
  for (const t of Object.values(found).flat()) {
    const al = t.album;
    if (!al?.id || !(al.artists ?? []).concat(t.artists ?? []).some(a => sameArtist(a.name, w.artist))) continue;
    if (!similar(al.name, w.album.replace(/\.{2,}$/, '')) && !similar(al.name, dz.title)) continue;
    const e = albums.get(al.id) ?? { album: al, hits: 0, pop: 0 };
    e.hits++; e.pop = Math.max(e.pop, t.popularity ?? 0); albums.set(al.id, e);
  }
  const best = [...albums.values()].sort((a, b) =>
    (b.album.type === 'album') - (a.album.type === 'album') ||
    (norm(b.album.name) === norm(w.album)) - (norm(a.album.name) === norm(w.album)) ||
    b.hits - a.hits || b.pop - a.pop)[0];
  if (!best) return { status: 'not found', note: `on Deezer as "${dz.title}" but no matching Spotify album` };
  const tracks = (await getJson(`${API}/lookup/album/${best.album.id}/tracks`)) ?? [];
  return { status: 'matched', album: best.album, tracks };
}

// ---------- run ----------
if (DRY) {
  const step = todo.length / DRY;
  todo = Array.from({ length: Math.min(DRY, todo.length) }, (_, i) => todo[Math.floor(i * step)]);
}
const db = DRY ? null : new DatabaseSync(DB_FILE);
let q;
if (db) {
  db.exec(`PRAGMA busy_timeout = 30000;
    CREATE TABLE IF NOT EXISTS added_albums (artist TEXT, album TEXT, status TEXT, album_id TEXT, note TEXT,
      tried_at TEXT DEFAULT (datetime('now')), PRIMARY KEY (artist, album));`);
  q = {
    tried: db.prepare('SELECT 1 FROM added_albums WHERE artist = ? AND album = ?'),
    save: db.prepare('INSERT OR REPLACE INTO added_albums (artist, album, status, album_id, note) VALUES (?,?,?,?,?)'),
    addAlbum: db.prepare(`INSERT OR IGNORE INTO albums (album_id, artist, album, release_date, album_type, label,
      total_tracks, artist_popularity, artist_genres, art_url) VALUES (?,?,?,?,?,?,?,?,?,?)`),
    restore: db.prepare('UPDATE albums SET removed = NULL WHERE album_id = ? AND removed IS NOT NULL'),
    addSong: db.prepare("INSERT OR IGNORE INTO songs (song_id, status, album_id, popularity, isrc) VALUES (?, 'done', ?, ?, ?)"),
    addGenre: db.prepare('INSERT OR IGNORE INTO song_genres (song_id, genre) VALUES (?, ?)'),
  };
  todo = todo.filter(w => !q.tried.get(w.artist, w.album));
  log(`[match] ${todo.length} albums still to try`);
}

const list = arr => (arr ?? []).filter(Boolean).join(', ');
let matched = 0, missed = 0, n = 0;
const total = todo.length, queue = [...todo];
await Promise.all(Array.from({ length: 3 }, async () => {
  for (let w; (w = queue.shift()); ) {
    let r;
    try { r = await match(w); } catch (e) { log(`[match] ${w.artist} — ${w.album}: ${e.message} (will retry next run)`); continue; }
    if (r.status === 'matched') {
      matched++;
      const al = r.album, lead = al.artists?.[0] ?? {};
      if (DRY) log(`  ✓ ${w.artist} — ${w.album}  →  ${list(al.artists?.map(a => a.name))} — ${al.name} (${al.release_date?.slice(0, 4)}, ${al.type}, ${r.tracks.length} tracks)`);
      else {
        db.exec('BEGIN');
        q.addAlbum.run(al.id, list(al.artists?.map(a => a.name)), al.name ?? null, al.release_date ?? null, al.type ?? null,
          al.label ?? null, al.total_tracks ?? r.tracks.length, lead.popularity ?? null, list(lead.genres), al.images?.[0]?.url ?? null);
        q.restore.run(al.id);
        for (const t of r.tracks) { q.addSong.run(t.id, al.id, t.popularity ?? null, t.isrc ?? null); if (w.genre) q.addGenre.run(t.id, w.genre); }
        q.save.run(w.artist, w.album, 'matched', al.id, null);
        db.exec('COMMIT');
      }
    } else {
      missed++;
      if (DRY) log(`  ✗ ${w.artist} — ${w.album}: ${r.note}`); else q.save.run(w.artist, w.album, r.status, null, r.note);
    }
    status('Matching albums to Spotify', n + 1, total);
    if (++n % 50 === 0) log(`[match] ${n}/${total}: ${matched} matched, ${missed} not found`);
    await sleep(150);
  }
}));
status('Finished', null, null, 'done');
log(`[match] done: ${matched} matched, ${missed} not found of ${total}`);

if (db) {
  const rows = db.prepare("SELECT artist, album, note FROM added_albums WHERE status != 'matched' ORDER BY artist, album").all();
  const cell = v => /[",\r\n]/.test(v ?? '') ? `"${v.replace(/"/g, '""')}"` : (v ?? '');
  writeFileSync('unmatched.csv', '﻿Artist,Album,Reason\r\n' + rows.map(r => [r.artist, r.album, r.note].map(cell).join(',')).join('\r\n') + '\r\n');
  log(`[match] ${rows.length} unmatched albums listed in unmatched.csv`);
  db.close();
}
