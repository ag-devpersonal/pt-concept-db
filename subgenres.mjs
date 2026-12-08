// Fills Tag 2 (Subgenre) for every album from the artist's detailed genres, e.g. for Yes:
//   "progressive rock, symphonic rock, art rock, album rock"
// The value is stored per album (albums.subgenre) and albums.mjs writes it to each of the album's songs.
//   node subgenres.mjs        then "node albums.mjs" to rebuild songs.csv and the browser. Re-runnable.
// Sources, in order: the artist's Spotify genres stored with the album; the same artist's genres on another
// of their albums; the genres Wikidata lists for artists Spotify has none for (from genres.mjs).
import { DatabaseSync } from 'node:sqlite';

const db = new DatabaseSync('albums.db');
db.exec('PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;');
try { db.exec('ALTER TABLE albums ADD COLUMN subgenre TEXT'); } catch {}
const has = n => !!db.prepare('SELECT 1 FROM sqlite_master WHERE name = ?').get(n);

/** "Progressive Rock,  art rock , progressive rock" -> "progressive rock, art rock" */
const clean = raw => [...new Set((raw ?? '').split(',').map(s => s.trim().toLowerCase()).filter(Boolean))].join(', ');

const albums = db.prepare("SELECT album_id, artist, artist_genres, subgenre FROM albums WHERE removed IS NULL").all();
const byArtist = new Map();
for (const a of albums) { const g = clean(a.artist_genres); if (g && !byArtist.has(a.artist)) byArtist.set(a.artist, g); }
const looked = new Map(has('artist_genre')
  ? db.prepare("SELECT artist, raw FROM artist_genre WHERE source = 'Wikidata' AND raw IS NOT NULL").all().map(r => [r.artist, clean(r.raw)]) : []);

const set = db.prepare('UPDATE albums SET subgenre = ? WHERE album_id = ?');
const count = { own: 0, artist: 0, wikidata: 0, none: 0, changed: 0 };
db.exec('BEGIN');
for (const a of albums) {
  let value = clean(a.artist_genres), from = 'own';
  if (!value) { value = byArtist.get(a.artist) ?? ''; from = 'artist'; }
  if (!value) { value = looked.get(a.artist) ?? ''; from = 'wikidata'; }
  count[value ? from : 'none']++;
  if ((a.subgenre ?? '') !== value) { set.run(value || null, a.album_id); count.changed++; }
}
db.exec('COMMIT');
const songs = db.prepare("SELECT COUNT(*) n, SUM(a.subgenre IS NOT NULL) tagged FROM tracks t JOIN albums a USING (album_id) WHERE a.removed IS NULL").get();
console.log(`${albums.length} albums: ${count.own} from the album's own artist genres, ${count.artist} from the artist's other albums, ${count.wikidata} from Wikidata, ${count.none} with none (${count.changed} updated)`);
console.log(`${songs.tagged} of ${songs.n} songs now have a subgenre. Run "node albums.mjs" to rebuild songs.csv and the browser.`);
db.close();
