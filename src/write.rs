//! Writing the cut-out as a sorted OSM PBF file.
use crate::block::{Meta, Node, Relation, Str, Tags, Way};
use crate::pipeline::pack;
use crate::proto::{put_bytes, put_int, put_sint, put_varint};
use std::collections::HashMap;
use std::io::{Result, Write};
use std::thread;

const PER_BLOCK: usize = 8000;

pub struct Bbox {
    pub west: i64,
    pub south: i64,
    pub east: i64,
    pub north: i64,
}

#[derive(Default)]
struct Strings<'a> {
    ids: HashMap<&'a [u8], u64>,
    table: Vec<u8>,
}

impl<'a> Strings<'a> {
    fn new() -> Self {
        let mut s = Strings::default();
        put_bytes(&mut s.table, 1, b""); // index 0 is reserved
        s
    }
    fn id(&mut self, s: &'a Str) -> u64 {
        let next = self.ids.len() as u64 + 1;
        *self.ids.entry(s).or_insert_with(|| {
            put_bytes(&mut self.table, 1, s);
            next
        })
    }
    fn block(self, group: Vec<u8>) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.table.len() + group.len() + 16);
        put_bytes(&mut out, 1, &self.table);
        put_bytes(&mut out, 2, &group);
        out
    }
}

/// A packed list of values, each stored as the difference from the one before.
#[derive(Default)]
struct Deltas(Vec<u8>, i64);

impl Deltas {
    fn push(&mut self, v: i64) {
        put_sint(&mut self.0, v - self.1);
        self.1 = v;
    }
}

fn nodes(chunk: &[Node]) -> Vec<u8> {
    let mut s = Strings::new();
    let [
        mut id,
        mut lat,
        mut lon,
        mut time,
        mut cs,
        mut uid,
        mut user,
    ]: [Deltas; 7] = Default::default();
    let (mut version, mut kv) = (Vec::new(), Vec::new());
    for n in chunk {
        id.push(n.id);
        lat.push(n.lat);
        lon.push(n.lon);
        put_varint(&mut version, n.meta.version as u64);
        time.push(n.meta.time);
        cs.push(n.meta.changeset);
        uid.push(n.meta.uid);
        user.push(s.id(&n.meta.user) as i64);
        for (k, v) in &n.tags {
            put_varint(&mut kv, s.id(k));
            put_varint(&mut kv, s.id(v));
        }
        kv.push(0);
    }
    let mut info = Vec::new();
    put_bytes(&mut info, 1, &version);
    for (f, d) in [(2, time), (3, cs), (4, uid), (5, user)] {
        put_bytes(&mut info, f, &d.0);
    }
    let mut dense = Vec::new();
    put_bytes(&mut dense, 1, &id.0);
    put_bytes(&mut dense, 5, &info);
    put_bytes(&mut dense, 8, &lat.0);
    put_bytes(&mut dense, 9, &lon.0);
    put_bytes(&mut dense, 10, &kv);
    let mut group = Vec::new();
    put_bytes(&mut group, 2, &dense);
    s.block(group)
}

fn common<'a>(id: i64, tags: &'a Tags, meta: &'a Meta, s: &mut Strings<'a>) -> Vec<u8> {
    let mut e = Vec::new();
    put_int(&mut e, 1, id as u64);
    let (mut keys, mut vals) = (Vec::new(), Vec::new());
    for (k, v) in tags {
        put_varint(&mut keys, s.id(k));
        put_varint(&mut vals, s.id(v));
    }
    if !tags.is_empty() {
        put_bytes(&mut e, 2, &keys);
        put_bytes(&mut e, 3, &vals);
    }
    let mut info = Vec::new();
    put_int(&mut info, 1, meta.version as u64);
    put_int(&mut info, 2, meta.time as u64);
    put_int(&mut info, 3, meta.changeset as u64);
    put_int(&mut info, 4, meta.uid as u64);
    put_int(&mut info, 5, s.id(&meta.user));
    put_bytes(&mut e, 4, &info);
    e
}

fn ways(chunk: &[Way]) -> Vec<u8> {
    let mut s = Strings::new();
    let mut group = Vec::new();
    for w in chunk {
        let mut e = common(w.id, &w.tags, &w.meta, &mut s);
        let mut refs = Deltas::default();
        w.refs.iter().for_each(|&r| refs.push(r));
        put_bytes(&mut e, 8, &refs.0);
        put_bytes(&mut group, 3, &e);
    }
    s.block(group)
}

fn relations(chunk: &[Relation]) -> Vec<u8> {
    let mut s = Strings::new();
    let mut group = Vec::new();
    for r in chunk {
        let mut e = common(r.id, &r.tags, &r.meta, &mut s);
        let (mut roles, mut ids, mut types) = (Vec::new(), Deltas::default(), Vec::new());
        for (t, id, role) in &r.members {
            put_varint(&mut roles, s.id(role));
            ids.push(*id);
            types.push(*t);
        }
        put_bytes(&mut e, 8, &roles);
        put_bytes(&mut e, 9, &ids.0);
        put_bytes(&mut e, 10, &types);
        put_bytes(&mut group, 4, &e);
    }
    s.block(group)
}

/// `replication` holds the input header's replication fields, copied over as they are.
pub fn write(
    out: &mut impl Write,
    bbox: &Bbox,
    replication: &[u8],
    n: &[Node],
    w: &[Way],
    r: &[Relation],
) -> Result<()> {
    let mut b = Vec::new();
    for (f, v) in [
        (1, bbox.west),
        (2, bbox.east),
        (3, bbox.north),
        (4, bbox.south),
    ] {
        put_varint(&mut b, f << 3);
        put_sint(&mut b, v * 100);
    }
    let mut header = Vec::new();
    put_bytes(&mut header, 1, &b);
    for feature in ["OsmSchema-V0.6", "DenseNodes"] {
        put_bytes(&mut header, 4, feature.as_bytes());
    }
    put_bytes(&mut header, 5, b"Sort.Type_then_ID");
    put_bytes(
        &mut header,
        16,
        concat!("osmcut/", env!("CARGO_PKG_VERSION")).as_bytes(),
    );
    header.extend_from_slice(replication);
    out.write_all(&pack("OSMHeader", &header))?;

    type Job<'a> = Box<dyn Fn() -> Vec<u8> + Sync + Send + 'a>;
    let jobs: Vec<Job> = (n
        .chunks(PER_BLOCK)
        .map(|c| Box::new(move || nodes(c)) as Job))
    .chain(
        w.chunks(PER_BLOCK)
            .map(|c| Box::new(move || ways(c)) as Job),
    )
    .chain(
        r.chunks(PER_BLOCK)
            .map(|c| Box::new(move || relations(c)) as Job),
    )
    .collect();
    let threads = thread::available_parallelism().map_or(4, |n| n.get());
    for batch in jobs.chunks(threads * 4) {
        let packed: Vec<Vec<u8>> = thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    scope.spawn(move || {
                        let mine = batch.iter().skip(t).step_by(threads);
                        mine.map(|job| pack("OSMData", &job())).collect::<Vec<_>>()
                    })
                })
                .collect();
            let mut per: Vec<_> = handles
                .into_iter()
                .map(|h| h.join().unwrap().into_iter())
                .collect();
            (0..batch.len())
                .map(|i| per[i % threads].next().unwrap())
                .collect()
        });
        for p in packed {
            out.write_all(&p)?;
        }
    }
    Ok(())
}
