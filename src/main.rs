//! Cut a bounding box out of an OSM planet file, with the same result as
//! `osmium extract --strategy smart`, but reading the big file once instead of three times.
//!
//! 1. One pass: keep nodes in the box, ways that touch them, relations that touch either.
//!    Along the way, note the first id of every blob.
//! 2. Then jump straight to the few blobs with what is still missing: parent relations,
//!    the other ways of multipolygons, and the nodes outside the box that kept ways use.
mod block;
mod idset;
mod pipeline;
mod proto;
mod write;

use anyhow::{Context, Result, bail, ensure};
use block::{Block, Node, Relation, Way};
use idset::IdSet;
use pipeline::{Plan, run};
use std::collections::{HashMap, HashSet};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;
use write::Bbox;

const USAGE: &str =
    "usage: osmcut IN.osm.pbf OUT.osm.pbf --bbox WEST,SOUTH,EAST,NORTH [--threads N]";

struct Args {
    input: PathBuf,
    output: PathBuf,
    bbox: Bbox,
    threads: usize,
}

fn args() -> Result<Args> {
    let (mut files, mut bbox) = (Vec::new(), None);
    let mut threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--bbox" | "-b" => {
                let v = it.next().context(USAGE)?;
                let c: Vec<i64> = v
                    .split(',')
                    .map(|x| Ok((x.trim().parse::<f64>()? * 1e7).round() as i64))
                    .collect::<Result<_>>()
                    .context("--bbox takes four numbers")?;
                let [west, south, east, north] = c[..] else {
                    bail!("--bbox takes four numbers")
                };
                ensure!(
                    west < east && south < north,
                    "--bbox order is west,south,east,north"
                );
                bbox = Some(Bbox {
                    west,
                    south,
                    east,
                    north,
                });
            }
            "--threads" => {
                threads = it
                    .next()
                    .context(USAGE)?
                    .parse()
                    .context("--threads takes a number")?
            }
            _ if a.starts_with('-') => bail!("{USAGE}"),
            _ => files.push(PathBuf::from(a)),
        }
    }
    let [input, output] = <[PathBuf; 2]>::try_from(files).ok().context(USAGE)?;
    ensure!(threads > 0, "--threads must be at least 1");
    Ok(Args {
        input,
        output,
        bbox: bbox.context(USAGE)?,
        threads,
    })
}

/// The blobs of one element type, as (first id, file offset), sorted.
#[derive(Default)]
struct Index(Vec<(i64, u64)>);

impl Index {
    /// Offsets of the blobs that would hold these ids, in file order.
    fn blobs(&self, ids: &HashSet<i64>) -> Vec<u64> {
        let mut at: Vec<u64> = ids
            .iter()
            .filter_map(|&id| {
                self.0
                    .partition_point(|&(first, _)| first <= id)
                    .checked_sub(1)
            })
            .map(|i| self.0[i].1)
            .collect();
        at.sort_unstable();
        at.dedup();
        at
    }
}

/// What one thread found in the big pass.
#[derive(Default)]
struct Found {
    index: [Vec<(i64, u64)>; 3],
    nodes: Vec<Node>,
    ways: Vec<Way>,
    relations: Vec<Relation>,
    /// (relation, relation that has it as a member)
    parents: Vec<(i64, i64)>,
    header: Vec<u8>,
    scratch: [Vec<i64>; 3],
}

/// The replication fields (32-34) say how fresh the data is; carry them over.
fn replication(header: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut r = proto::Reader::new(header);
    while let Some((f, v)) = r.field()? {
        match (f, v) {
            (4, v) => {
                let v = v.bytes()?;
                let known = [&b"OsmSchema-V0.6"[..], b"DenseNodes"].contains(&v);
                ensure!(
                    known,
                    "the file needs a feature I don't know: {}",
                    String::from_utf8_lossy(v)
                );
            }
            (32 | 33, proto::Value::Int(v)) => proto::put_int(&mut out, f, v),
            (34, proto::Value::Bytes(b)) => proto::put_bytes(&mut out, f, b),
            _ => {}
        }
    }
    Ok(out)
}

fn is_multipolygon(r: &Relation) -> bool {
    r.tags
        .iter()
        .find(|(k, _)| &**k == b"type")
        .is_some_and(|(_, v)| &**v == b"multipolygon")
}

/// Read just the blobs holding `ids` and pick those elements out.
fn fetch<T: Send>(
    a: &Args,
    index: &Index,
    ids: &HashSet<i64>,
    pick: impl Fn(&Block, &[u8], &mut Vec<T>) -> Result<()> + Sync,
) -> Result<(Vec<T>, usize)> {
    let blobs = index.blobs(ids);
    let found = run(
        &a.input,
        Plan::Only(&blobs),
        a.threads,
        |_| {},
        Vec::new,
        |out, _, data, _| {
            let block = Block::parse(data)?;
            block
                .groups
                .iter()
                .try_for_each(|&(_, g)| pick(&block, g, out))
        },
    )?;
    Ok((found.into_iter().flatten().collect(), blobs.len()))
}

fn cut(a: &Args) -> Result<()> {
    let start = Instant::now();
    let size = std::fs::metadata(&a.input)
        .with_context(|| format!("cannot open {}", a.input.display()))?
        .len();
    let b = &a.bbox;
    let (node_ids, way_ids) = (IdSet::new(), IdSet::new());

    let shown = Mutex::new(0);
    let progress = |done: u64| {
        let mut shown = shown.lock().unwrap();
        let pct = done * 100 / size.max(1);
        if pct >= *shown + 5 {
            *shown = pct;
            let s = start.elapsed().as_secs_f64();
            eprintln!("{pct:3}%  {s:6.0} s  {:.0} MB/s", done as f64 / 1e6 / s);
        }
    };
    let found = run(
        &a.input,
        Plan::Everything,
        a.threads,
        progress,
        Found::default,
        |f, blob, data, gate| {
            if blob.header {
                f.header = replication(data)?;
                return Ok(());
            }
            let block = Block::parse(data)?;
            let Some(&(first_kind, _)) = block.groups.first() else {
                return Ok(());
            };
            // A blob with several types is listed under each; the first id only sorts the first one.
            for kind in 0..3u8 {
                if block.groups.iter().any(|g| g.0 == kind) {
                    let first = if kind == first_kind {
                        block.first_id()?
                    } else {
                        0
                    };
                    f.index[kind as usize].push((first, blob.offset));
                }
            }
            for &(kind, group) in &block.groups {
                if kind > 0 {
                    gate.wait(blob.index, kind);
                }
                match kind {
                    0 => {
                        let from = f.nodes.len();
                        let lat_ok = |lat| lat >= b.south && lat <= b.north;
                        let inside = |_, lat, lon| lat_ok(lat) && lon >= b.west && lon <= b.east;
                        block.nodes(group, &mut f.scratch, lat_ok, inside, &mut f.nodes)?;
                        f.nodes[from..].iter().for_each(|n| {
                            node_ids.insert(n.id);
                        });
                    }
                    1 => {
                        let from = f.ways.len();
                        let touches = |_, refs: &[i64]| refs.iter().any(|&r| node_ids.contains(r));
                        block.ways(group, &mut f.scratch[0], touches, &mut f.ways)?;
                        f.ways[from..].iter().for_each(|w| {
                            way_ids.insert(w.id);
                        });
                    }
                    _ => {
                        let parents = &mut f.parents;
                        let touches = |id, members: &[(u8, i64)]| {
                            parents.extend(members.iter().filter(|m| m.0 == 2).map(|m| (m.1, id)));
                            members.iter().any(|&(t, m)| {
                                (t == 0 && node_ids.contains(m)) || (t == 1 && way_ids.contains(m))
                            })
                        };
                        block.relations(group, touches, &mut f.relations)?;
                    }
                }
            }
            Ok(())
        },
    )?;

    let mut index: [Index; 3] = Default::default();
    let (mut nodes, mut ways, mut relations, mut pairs) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut header = Vec::new();
    for f in found {
        for (all, some) in index.iter_mut().zip(f.index) {
            all.0.extend(some);
        }
        nodes.extend(f.nodes);
        ways.extend(f.ways);
        relations.extend(f.relations);
        pairs.extend(f.parents);
        header.extend(f.header);
    }
    for i in &mut index {
        i.0.sort_unstable_by_key(|&(_, offset)| offset);
        ensure!(
            i.0.is_sorted(),
            "the file is not sorted by type and id; sort it with `osmium sort` first"
        );
    }
    let scan = start.elapsed();
    eprintln!(
        "read the file in {:.1} s: {} nodes, {} ways, {} relations touch the box",
        scan.as_secs_f64(),
        nodes.len(),
        ways.len(),
        relations.len()
    );

    // Everything above a kept relation, all the way up.
    let mut parents: HashMap<i64, Vec<i64>> = HashMap::new();
    for (child, parent) in pairs {
        parents.entry(child).or_default().push(parent);
    }
    let mut have: HashSet<i64> = relations.iter().map(|r| r.id).collect();
    let mut todo: Vec<i64> = have.iter().copied().collect();
    let mut missing = HashSet::new();
    while let Some(id) = todo.pop() {
        for &p in parents.get(&id).into_iter().flatten() {
            if have.insert(p) {
                missing.insert(p);
                todo.push(p);
            }
        }
    }

    // Multipolygons come whole. The parents fetched next do not, as in osmium.
    let (mut need_ways, mut need_nodes) = (HashSet::new(), HashSet::new());
    for r in relations.iter().filter(|r| is_multipolygon(r)) {
        for &(kind, id, _) in &r.members {
            match kind {
                0 if !node_ids.contains(id) => _ = need_nodes.insert(id),
                1 if !way_ids.contains(id) => _ = need_ways.insert(id),
                _ => {}
            }
        }
    }
    let (more, rel_blobs) = fetch(a, &index[2], &missing, |b, g, out| {
        b.relations(g, |id, _| missing.contains(&id), out)
    })?;
    relations.extend(more);
    let (more, way_blobs) = fetch(a, &index[1], &need_ways, |b, g, out| {
        b.ways(g, &mut Vec::new(), |id, _| need_ways.contains(&id), out)
    })?;
    ways.extend(more);
    need_nodes.extend(
        ways.iter()
            .flat_map(|w| &w.refs)
            .filter(|&&r| !node_ids.contains(r)),
    );
    let (more, node_blobs) = fetch(a, &index[0], &need_nodes, |b, g, out| {
        b.nodes(
            g,
            &mut Default::default(),
            |_| true,
            |id, _, _| need_nodes.contains(&id),
            out,
        )
    })?;
    nodes.extend(more);
    let filled = start.elapsed();
    eprintln!(
        "went back for {node_blobs} node, {way_blobs} way and {rel_blobs} relation blobs in {:.1} s",
        (filled - scan).as_secs_f64()
    );

    nodes.sort_unstable_by_key(|n| n.id);
    ways.sort_unstable_by_key(|w| w.id);
    relations.sort_unstable_by_key(|r| r.id);
    save(&a.output, b, &header, &nodes, &ways, &relations)?;
    eprintln!(
        "wrote {} nodes, {} ways, {} relations in {:.1} s",
        nodes.len(),
        ways.len(),
        relations.len(),
        (start.elapsed() - filled).as_secs_f64()
    );
    eprintln!("total {:.1} s", start.elapsed().as_secs_f64());
    Ok(())
}

/// Write next to the target and rename, so a failed run never leaves half a file under its name.
fn save(path: &Path, b: &Bbox, header: &[u8], n: &[Node], w: &[Way], r: &[Relation]) -> Result<()> {
    let mut part = path.as_os_str().to_owned();
    part.push(".part");
    let mut out = BufWriter::new(
        std::fs::File::create(&part).with_context(|| format!("cannot write {}", path.display()))?,
    );
    write::write(&mut out, b, header, n, w, r)?;
    out.flush()?;
    drop(out);
    std::fs::rename(&part, path)?;
    Ok(())
}

fn main() -> Result<()> {
    cut(&args()?)
}
