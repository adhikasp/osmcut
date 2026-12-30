# osmcut

Cuts cities out of an [OpenStreetMap planet file](https://planet.openstreetmap.org), any number of them in one
read. Each result holds the same elements as `osmium extract --strategy smart` with its default options, but the
planet is read once instead of three times.

    osmcut planet.osm.pbf singapore.osm.pbf --bbox 103.55,1.15,104.15,1.50

    osmcut planet.osm.pbf \
        singapore.osm.pbf  --bbox 103.55,1.15,104.15,1.50 \
        jakarta.osm.pbf    --bbox 106.65,-6.40,107.00,-6.05 \
        yogyakarta.osm.pbf --bbox 110.0,-8.2,110.9,-7.5

A box is `WEST,SOUTH,EAST,NORTH` in degrees. Each output goes with its own `--bbox`, in the same order.
`--threads N` limits the threads that unpack and search; the default is all of them.

## Install

    cargo install --git https://github.com/adhikasp/osmcut

It needs a recent stable Rust and a C compiler (for libdeflate). Tested on Linux. For Windows, cross-compile from
Linux with mingw-w64:

    rustup target add x86_64-pc-windows-gnu
    cargo build --release --target x86_64-pc-windows-gnu

## What you get

- every node in the box;
- every way with a node in the box, whole, so also its nodes outside;
- every relation with one of those nodes or ways as a member, and the relations above it;
- all ways and nodes of multipolygons that touch the box.

Versions, timestamps, changesets, users and the planet's replication fields come along.

The input must be sorted by type and id, as planet files and most extracts are, and compressed with zlib.
osmcut stops with a message if it is not.

## How it works

1. One pass over the file keeps what lies in or touches any of the boxes, and notes the first id of every blob.
   Ways wait for the nodes before them and relations for the ways, so the order of the file does the work of
   the extra passes.
2. Each box picks its own from that and lists what it still misses: parent relations, the other ways of
   multipolygons, and the nodes outside the box that its ways use.
3. Only the blobs that hold something missing are read again, once for all boxes, 32 requests at a time so the
   disk can order them.

Two threads take turns reading 8 MB chunks ahead; on Windows they go past the system's cache.

## Speed

From the 2026-12-21 planet (96.6 GB) on a SATA hard disk, Ryzen 5 5600, Windows, one run each:

| | Boxes | Pass over the file | Going back | Total |
|---|---|---|---|---|
| osmium 1.19.1 | Singapore | | | 33 min 24 s |
| osmcut | Singapore | 592 s | 25 s | 10 min 18 s |
| osmcut | Singapore, Jakarta, Yogyakarta | 655 s | 126 s | 13 min 17 s |

osmcut's Singapore was compared with osmium's element by element: no differences.

The hard disk is the limit: it gives 170-180 MB/s at best, while the 12 threads get through 640-970 MB/s when
the data is already in memory.

## License

MIT. OpenStreetMap data itself is under the [ODbL](https://www.openstreetmap.org/copyright).
