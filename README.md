# osmcut

Cuts a bounding box out of an OpenStreetMap planet file. The result holds the same elements as
`osmium extract --strategy smart` (default options), but the big file is read once instead of three times.

    osmcut planet.osm.pbf city.osm.pbf --bbox WEST,SOUTH,EAST,NORTH [--threads N]

How it works:

1. One pass over the file keeps nodes in the box, ways that touch them and relations that touch either,
   and notes the first id in every blob.
2. It then seeks straight to the blobs holding what is still missing: parent relations, the other ways of
   multipolygons, and the nodes outside the box that kept ways use.

The input must be sorted by type and id (planet files are) and zlib-compressed.

## Speed

Singapore box from the 2026-12-21 planet (96.6 GB) on a SATA hard disk, Ryzen 5 5600, Windows, below-normal
priority, one run each, outputs identical:

| | Whole file | Going back for the rest | Total |
|---|---|---|---|
| osmium 1.19.1 | | | 33 min 24 s |
| osmcut, one buffered reader | 666 s (145 MB/s) | 50 s | 11 min 56 s |
| osmcut, reading ahead | 592 s (163 MB/s) | 25 s | 10 min 18 s |

The hard disk is the limit. It gives 170-180 MB/s at best with any way of reading, while 12 threads get through
640-970 MB/s when the data is already in memory. From a SATA SSD a 3 GB sample ran at 517 MB/s.

Two threads take turns reading 8 MB chunks ahead, past the system's cache (`src/disk.rs`), and the blobs of step 2
are requested 32 at a time so the disk can order them.
