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
