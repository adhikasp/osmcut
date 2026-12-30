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

Singapore box from the 2026-12-21 planet (about 90 GiB) on a SATA hard disk, Ryzen 5 5600, Windows, below-normal
priority, one run each: osmium 1.19.1 33 min 24 s, osmcut 11 min 56 s. The outputs match element by element.
Most of the time is the disk: the single pass ran at 145 MB/s.
