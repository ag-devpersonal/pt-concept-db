// Tidies Wikidata birthplaces that are a building rather than a town (e.g. "Lenox Hill Hospital, United States"):
// the place is replaced by the town or district Wikidata says it is located in.
//   node locations-fix.mjs
import { DatabaseSync } from 'node:sqlite';
const db = new DatabaseSync('albums.db');
db.exec('PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 30000;');
const BUILDING = /hospital|medical cent|clinic|infirmary|maternity|health cent|nursing home|sanatorium|air force base|army base|naval/i;
const rows = db.prepare('SELECT artist_id, location FROM artist_wd WHERE location IS NOT NULL').all().filter(r => BUILDING.test(r.location.split(', ')[0]));
console.log(rows.length + ' artists have a building as their location');
const setWd = db.prepare('UPDATE artist_wd SET location = ? WHERE artist_id = ?');
const setLoc = db.prepare('UPDATE artist_locations SET location = ?1 WHERE location = ?2');
const named = v => v && !/^Q\d+$/.test(v) ? v : null;
let fixed = 0;
for (let i = 0; i < rows.length; i += 100) {
  const part = rows.slice(i, i + 100);
  const query = `SELECT ?sid ?cityLabel ?countryLabel WHERE {
    VALUES ?sid { ${part.map(r => `"${r.artist_id}"`).join(' ')} } ?a wdt:P1902 ?sid; wdt:P19 ?born.
    ?born wdt:P131 ?city. OPTIONAL { ?born wdt:P17 ?country }
    SERVICE wikibase:label { bd:serviceParam wikibase:language "en". } }`;
  const res = await fetch('https://query.wikidata.org/sparql', { method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/sparql-results+json', 'user-agent': 'album-metadata-script/1.0' },
    body: 'query=' + encodeURIComponent(query) });
  if (!res.ok) { console.log('HTTP ' + res.status); continue; }
  const best = new Map();
  for (const b of (await res.json()).results.bindings) {
    const city = named(b.cityLabel?.value), country = named(b.countryLabel?.value);
    if (city && !BUILDING.test(city) && !best.has(b.sid.value)) best.set(b.sid.value, country && country !== city ? `${city}, ${country}` : city);
  }
  for (const r of part) {
    const loc = best.get(r.artist_id); if (!loc) continue;
    setWd.run(loc, r.artist_id); setLoc.run(loc, r.location); fixed++;
    if (fixed <= 8) console.log(`  ${r.location}  ->  ${loc}`);
  }
}
console.log(fixed + ' fixed');
db.close();
