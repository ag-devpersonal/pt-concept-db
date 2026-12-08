# pt-concept-db

A local music metadata database (albums, songs, artists) with a small browser for it.
Work in progress.

Needs Node 22.5 or newer (uses the built-in `node:sqlite`); no packages to install.

## The database

`albums.db` is not in the repository (it is over GitHub's file size limit). Download
`albums.db.gz` from the latest release, unpack it next to the scripts, then:

```
node albums.mjs            # rebuild albums.csv, songs.csv, artists.csv and albums.html
node albums.mjs --serve    # browse at http://localhost:4173
```

## Scripts

| Script | What it fills in |
| --- | --- |
| `albums.mjs` | Albums, tracks, popularity, main genre (Tag 1), exports and the browser |
| `add-albums.mjs` | Adds more albums from a list |
| `genres.mjs` | Main genre for artists that came without one |
| `subgenres.mjs` | Tag 2 (Subgenre) from each artist's detailed genres |
| `locations.mjs`, `locations-mb.mjs`, `locations-mb-areas.mjs` | Raw artist locations from Wikidata and MusicBrainz |
| `locations-resolve.mjs` | Turns the raw locations into "City, State, Country" |

Every script can be run again; finished lookups are kept in the database and skipped.

## Song columns

Track, Title, Artist, Album, Year, Length, Last Modified, Filename, Cover, Tag 1 (Genre),
Tag 2 (Subgenre), Tag 3 (Similar Artist), Tag 4 (Mood), Tag 5, Song Tag, Popularity,
Location, thumbUp, thumbDown, skips, plays, avgPlaytime, usertag1, preview_url.

Tags 3 to 5 are still empty. `preview_url` is filled in the first time a song is selected
in the browser.
