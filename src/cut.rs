//! The cutting itself.
//!
//! 1. One pass over the file keeps the nodes in any of the boxes, the ways that touch them and
//!    the relations that touch either, and notes the first id of every blob.
//! 2. From those, each box picks its own and lists what it still misses: parent relations, the
//!    other ways of multipolygons, and the nodes outside the box that its ways use.
//! 3. Only the blobs that hold something missing are read again, once for all boxes.
use crate::bbox::Bbox;
use crate::block::{Block, NODE, Node, RELATION, Relation, WAY, Way};
use crate::idset::IdSet;
use crate::pipeline::{Gate, run, visit};
use crate::{proto, write};
use anyhow::{Context, Result, ensure};
use std::collections::{HashMap, HashSet};
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

/// One box and the file it goes to.
pub struct Cut {
    pub output: PathBuf,
    pub bbox: Bbox,
}

/// Where a blob is in the file: (offset, length).
type Place = (u64, usize);

/// The blobs of one element type, each with its first id, in file order.
#[derive(Default)]
struct Index(Vec<(i64, Place)>);

impl Index {
    /// Places of the blobs that would hold these ids, in file order.
    fn blobs(&self, ids: &HashSet<i64>) -> Vec<Place> {
        let before = |&id: &i64| self.0.partition_point(|&(first, _)| first <= id);
        let mut at: Vec<Place> = ids
            .iter()
            .filter_map(|id| Some(self.0[before(id).checked_sub(1)?].1))
            .collect();
        at.sort_unstable();
        at.dedup();
        at
    }
}

/// What the big pass found.
#[derive(Default)]
struct Found {
    /// By element type.
    index: [Index; 3],
    nodes: Vec<Node>,
    ways: Vec<Way>,
    relations: Vec<Relation>,
    /// (relation, relation that has it as a member), for the whole file.
    parents: Vec<(i64, i64)>,
    /// The input header's replication fields.
    header: Vec<u8>,
}

impl Found {
    fn add(&mut self, other: Found) {
        for (all, some) in self.index.iter_mut().zip(other.index) {
            all.0.extend(some.0);
        }
        self.nodes.extend(other.nodes);
        self.ways.extend(other.ways);
        self.relations.extend(other.relations);
        self.parents.extend(other.parents);
        self.header.extend(other.header);
    }
}

/// The big pass, shared by all its threads.
struct Pass<'a> {
    cuts: &'a [Cut],
    /// Nodes in any box, and ways that touch them.
    nodes: IdSet,
    ways: IdSet,
}

impl Pass<'_> {
    fn blob(
        &self,
        (found, scratch): &mut (Found, [Vec<i64>; 3]),
        (index, place): (usize, Place),
        data: &[u8],
        gate: &Gate,
    ) -> Result<()> {
        let block = Block::parse(data)?;
        let Some(&(first_kind, _)) = block.groups.first() else {
            return Ok(());
        };
        // A blob with several types is listed under each; its first id only says something
        // about the first type.
        for kind in [NODE, WAY, RELATION] {
            if block.groups.iter().any(|g| g.0 == kind) {
                let first = if kind == first_kind {
                    block.first_id()?
                } else {
                    0
                };
                found.index[kind as usize].0.push((first, place));
            }
        }
        for &(kind, group) in &block.groups {
            if kind != NODE {
                gate.wait(index, kind);
            }
            match kind {
                NODE => {
                    let possible = |lat| self.cuts.iter().any(|c| c.bbox.has_lat(lat));
                    let keep = |id, lat, lon| {
                        let hit = self.cuts.iter().any(|c| c.bbox.contains(lat, lon));
                        if hit {
                            self.nodes.insert(id);
                        }
                        hit
                    };
                    block.nodes(group, scratch, possible, keep, &mut found.nodes)?;
                }
                WAY => {
                    let keep = |id, refs: &[i64]| {
                        let hit = refs.iter().any(|&r| self.nodes.contains(r));
                        if hit {
                            self.ways.insert(id);
                        }
                        hit
                    };
                    block.ways(group, &mut scratch[0], keep, &mut found.ways)?;
                }
                _ => {
                    let parents = &mut found.parents;
                    let keep = |id, members: &[(u8, i64)]| {
                        let children = members.iter().filter(|m| m.0 == RELATION);
                        parents.extend(children.map(|m| (m.1, id)));
                        members.iter().any(|&(kind, m)| match kind {
                            NODE => self.nodes.contains(m),
                            WAY => self.ways.contains(m),
                            _ => false,
                        })
                    };
                    block.relations(group, keep, &mut found.relations)?;
                }
            }
        }
        Ok(())
    }
}

fn scan(input: &Path, cuts: &[Cut], threads: usize, start: Instant) -> Result<Found> {
    let size = std::fs::metadata(input)
        .with_context(|| format!("cannot open {}", input.display()))?
        .len();
    let shown = Mutex::new(0);
    let progress = |done: u64| {
        let mut shown = shown.lock().unwrap();
        let percent = done * 100 / size.max(1);
        if percent >= *shown + 5 {
            *shown = percent;
            let s = start.elapsed().as_secs_f64();
            eprintln!("{percent:3}%  {s:6.0} s  {:.0} MB/s", done as f64 / 1e6 / s);
        }
    };
    let pass = Pass {
        cuts,
        nodes: IdSet::new(),
        ways: IdSet::new(),
    };
    let states = run(
        input,
        threads,
        progress,
        Default::default,
        |state: &mut (Found, _), blob, data, gate| {
            if blob.header {
                state.0.header = replication(data)?;
                return Ok(());
            }
            pass.blob(state, (blob.index, (blob.offset, blob.len)), data, gate)
        },
    )?;
    let mut all = Found::default();
    states.into_iter().for_each(|(found, _)| all.add(found));
    for index in &mut all.index {
        index.0.sort_unstable_by_key(|&(_, place)| place);
        ensure!(
            index.0.is_sorted_by_key(|&(first, _)| first),
            "the file is not sorted by type and id; sort it with `osmium sort` first"
        );
    }
    Ok(all)
}

/// The replication fields (32-34) say how fresh the data is; carry them over.
fn replication(header: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut r = proto::Reader::new(header);
    while let Some((f, v)) = r.field()? {
        match (f, v) {
            (4, v) => {
                let v = v.bytes()?;
                ensure!(
                    [&b"OsmSchema-V0.6"[..], b"DenseNodes"].contains(&v),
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

/// What goes into one box's file, apart from the nodes inside the box.
struct Picked {
    outside_nodes: HashSet<i64>,
    ways: HashSet<i64>,
    /// Those of the ways that lie outside the box as a whole.
    outside_ways: Vec<i64>,
    relations: HashSet<i64>,
}

impl Picked {
    fn new(bbox: &Bbox, found: &Found, parents: &HashMap<i64, Vec<i64>>) -> Self {
        let inside = IdSet::new();
        for n in &found.nodes {
            if bbox.contains(n.lat, n.lon) {
                inside.insert(n.id);
            }
        }
        let mut p = Picked {
            outside_nodes: HashSet::new(),
            ways: HashSet::new(),
            outside_ways: Vec::new(),
            relations: HashSet::new(),
        };
        for w in &found.ways {
            if w.refs.iter().any(|&r| inside.contains(r)) {
                p.ways.insert(w.id);
                let outside = w.refs.iter().filter(|&&r| !inside.contains(r));
                p.outside_nodes.extend(outside);
            }
        }
        let touching: Vec<&Relation> = found
            .relations
            .iter()
            .filter(|r| {
                r.members.iter().any(|&(kind, id, _)| match kind {
                    NODE => inside.contains(id),
                    WAY => p.ways.contains(&id),
                    _ => false,
                })
            })
            .collect();
        // Multipolygons come whole. The parents added below do not, as in osmium.
        for r in touching.iter().filter(|r| r.is_multipolygon()) {
            for &(kind, id, _) in &r.members {
                match kind {
                    NODE if !inside.contains(id) => _ = p.outside_nodes.insert(id),
                    WAY if p.ways.insert(id) => p.outside_ways.push(id),
                    _ => {}
                }
            }
        }
        // Everything above a touching relation, all the way up.
        let mut todo: Vec<i64> = touching.iter().map(|r| r.id).collect();
        while let Some(id) = todo.pop() {
            if p.relations.insert(id) {
                todo.extend(parents.get(&id).into_iter().flatten());
            }
        }
        p
    }
}

/// Add the elements of one type in `wanted` that `have` lacks, reading just the blobs that hold them, and
/// leave `have` sorted by id. Returns the number of blobs read.
fn complete<'w, T: Send>(
    input: &Path,
    kind: u8,
    index: &Index,
    have: &mut Vec<T>,
    id: impl Fn(&T) -> i64,
    wanted: impl Iterator<Item = &'w HashSet<i64>>,
    pick: impl Fn(&Block, &[u8], &HashSet<i64>, &mut Vec<T>) -> Result<()> + Sync,
) -> Result<usize> {
    have.sort_unstable_by_key(&id);
    let known = |i: &i64| have.binary_search_by_key(i, &id).is_ok();
    let missing: HashSet<i64> = wanted.flatten().filter(|i| !known(i)).copied().collect();
    let places = index.blobs(&missing);
    have.extend(visit(input, &places, |data, out| {
        let block = Block::parse(data)?;
        let mut groups = block.groups.iter().filter(|g| g.0 == kind);
        groups.try_for_each(|&(_, g)| pick(&block, g, &missing, out))
    })?);
    have.sort_unstable_by_key(&id);
    Ok(places.len())
}

/// Find out now, not after ten minutes, that an output can't be written.
fn check_outputs(input: &Path, cuts: &[Cut]) -> Result<()> {
    let mut seen = vec![
        input
            .canonicalize()
            .with_context(|| format!("cannot open {}", input.display()))?,
    ];
    for Cut { output, .. } in cuts {
        let name = output.file_name().context("an output has no file name")?;
        let folder = match output.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let folder = folder
            .canonicalize()
            .with_context(|| format!("no folder for {}", output.display()))?;
        let full = folder.join(name);
        ensure!(!full.is_dir(), "{} is a folder", output.display());
        ensure!(
            !seen.contains(&full),
            "{} is used more than once",
            output.display()
        );
        seen.push(full);
    }
    Ok(())
}

pub fn cut(input: &Path, cuts: &[Cut], threads: usize) -> Result<()> {
    check_outputs(input, cuts)?;
    let start = Instant::now();
    let mut lap = 0.0;
    let mut lap = || {
        let now = start.elapsed().as_secs_f64();
        now - std::mem::replace(&mut lap, now)
    };

    let mut found = scan(input, cuts, threads, start)?;
    eprintln!(
        "read the file in {:.1} s: {} nodes, {} ways, {} relations touch a box",
        lap(),
        found.nodes.len(),
        found.ways.len(),
        found.relations.len()
    );

    let mut parents: HashMap<i64, Vec<i64>> = HashMap::new();
    for &(child, parent) in &found.parents {
        parents.entry(child).or_default().push(parent);
    }
    let mut picked: Vec<Picked> = cuts
        .iter()
        .map(|c| Picked::new(&c.bbox, &found, &parents))
        .collect();

    let relation_blobs = complete(
        input,
        RELATION,
        &found.index[RELATION as usize],
        &mut found.relations,
        |r| r.id,
        picked.iter().map(|p| &p.relations),
        |b, group, ids, out| b.relations(group, |id, _| ids.contains(&id), out),
    )?;
    let way_blobs = complete(
        input,
        WAY,
        &found.index[WAY as usize],
        &mut found.ways,
        |w| w.id,
        picked.iter().map(|p| &p.ways),
        |b, group, ids, out| b.ways(group, &mut Vec::new(), |id, _| ids.contains(&id), out),
    )?;
    for p in &mut picked {
        for id in &p.outside_ways {
            if let Ok(i) = found.ways.binary_search_by_key(id, |w| w.id) {
                p.outside_nodes.extend(&found.ways[i].refs);
            }
        }
    }
    let node_blobs = complete(
        input,
        NODE,
        &found.index[NODE as usize],
        &mut found.nodes,
        |n| n.id,
        picked.iter().map(|p| &p.outside_nodes),
        |b, group, ids, out| {
            let keep = |id, _, _| ids.contains(&id);
            b.nodes(group, &mut Default::default(), |_| true, keep, out)
        },
    )?;
    eprintln!(
        "went back for {node_blobs} node, {way_blobs} way and {relation_blobs} relation blobs in {:.1} s",
        lap()
    );

    for (c, p) in cuts.iter().zip(&picked) {
        let inside = |n: &&Node| c.bbox.contains(n.lat, n.lon) || p.outside_nodes.contains(&n.id);
        let nodes: Vec<&Node> = found.nodes.iter().filter(inside).collect();
        let ways: Vec<&Way> = found
            .ways
            .iter()
            .filter(|w| p.ways.contains(&w.id))
            .collect();
        let relations = found.relations.iter();
        let relations: Vec<&Relation> = relations.filter(|r| p.relations.contains(&r.id)).collect();
        save(c, &found.header, &nodes, &ways, &relations)?;
        eprintln!(
            "{}: {} nodes, {} ways, {} relations in {:.1} s",
            c.output.display(),
            nodes.len(),
            ways.len(),
            relations.len(),
            lap()
        );
    }
    eprintln!("total {:.1} s", start.elapsed().as_secs_f64());
    Ok(())
}

/// Write next to the target and rename, so a failed run never leaves half a file under its name.
fn save(
    Cut { output, bbox }: &Cut,
    header: &[u8],
    nodes: &[&Node],
    ways: &[&Way],
    relations: &[&Relation],
) -> Result<()> {
    let mut part = output.as_os_str().to_owned();
    part.push(".part");
    let file = std::fs::File::create(&part)
        .with_context(|| format!("cannot write {}", output.display()))?;
    let mut out = BufWriter::new(file);
    write::write(&mut out, bbox, header, nodes, ways, relations)?;
    out.into_inner()?.sync_all()?;
    std::fs::rename(&part, output)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::{Meta, Tags};
    use crate::pipeline::Blob;

    /// The same small, made-up numbers every time.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, sides: i64) -> i64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
            (self.0 >> 33) as i64 % sides
        }
    }

    type World = (Vec<Node>, Vec<Way>, Vec<Relation>);

    /// Enough of everything to fill several blobs. Ids have gaps, and some members don't exist.
    fn world() -> World {
        let mut d = Dice(7);
        let meta = |id: i64| Meta {
            version: id % 9 + 1,
            time: 1_700_000_000 + id,
            changeset: id * 3,
            uid: id % 50,
            user: format!("user {}", id % 50).into_bytes().into(),
        };
        let tag = |k: &str, v: &str| (k.as_bytes().into(), v.as_bytes().into());
        let nodes = (1..30_000)
            .map(|i| Node {
                id: i * 2,
                lat: d.roll(120_000_000),
                lon: d.roll(120_000_000) - 20_000_000,
                meta: meta(i),
                tags: if i % 7 == 0 {
                    vec![tag("shop", "bakery")]
                } else {
                    Tags::new()
                },
            })
            .collect();
        let ways = (1..20_000)
            .map(|i| Way {
                id: i * 3,
                meta: meta(i),
                tags: vec![tag("name", &format!("way {i}"))],
                refs: (0..2 + i % 4).map(|_| 2 * (1 + d.roll(29_999))).collect(),
            })
            .collect();
        let relations = (1..18_000)
            .map(|i| Relation {
                id: i,
                meta: meta(i),
                tags: vec![tag(
                    "type",
                    if i % 2 == 0 { "multipolygon" } else { "route" },
                )],
                members: (0..1 + i % 3)
                    .map(|_| {
                        let (kind, ids) =
                            [(0, 70_000), (1, 70_000), (2, 18_000)][d.roll(3) as usize];
                        (kind, 1 + d.roll(ids), b"part"[..].into())
                    })
                    .collect(),
            })
            .collect();
        (nodes, ways, relations)
    }

    fn read(path: &Path) -> World {
        let work = |w: &mut World, blob: &Blob, data: &[u8], _: &Gate| {
            let block = Block::parse(data)?;
            if !blob.header {
                for &(kind, g) in &block.groups {
                    match kind {
                        NODE => block.nodes(
                            g,
                            &mut Default::default(),
                            |_| true,
                            |_, _, _| true,
                            &mut w.0,
                        )?,
                        WAY => block.ways(g, &mut Vec::new(), |_, _| true, &mut w.1)?,
                        _ => block.relations(g, |_, _| true, &mut w.2)?,
                    }
                }
            }
            Ok(())
        };
        run(path, 1, |_| (), World::default, work)
            .unwrap()
            .remove(0)
    }

    /// The ids a box should get, worked out the slow and obvious way.
    fn expected(b: &Bbox, (nodes, ways, relations): &World) -> [Vec<i64>; 3] {
        let inside: HashSet<i64> = nodes
            .iter()
            .filter(|n| b.contains(n.lat, n.lon))
            .map(|n| n.id)
            .collect();
        let touching_ways: HashSet<i64> = ways
            .iter()
            .filter(|w| w.refs.iter().any(|r| inside.contains(r)))
            .map(|w| w.id)
            .collect();
        let mut keep = [inside.clone(), touching_ways.clone(), HashSet::new()];
        for r in relations {
            let touches = r.members.iter().any(|m| {
                m.0 == NODE && inside.contains(&m.1) || m.0 == WAY && touching_ways.contains(&m.1)
            });
            if touches {
                keep[2].insert(r.id);
                for m in r
                    .members
                    .iter()
                    .filter(|m| m.0 != RELATION && r.is_multipolygon())
                {
                    keep[m.0 as usize].insert(m.1);
                }
            }
        }
        loop {
            let above = |r: &&Relation| {
                let mut children = r.members.iter().filter(|m| m.0 == RELATION);
                !keep[2].contains(&r.id) && children.any(|m| keep[2].contains(&m.1))
            };
            let more: Vec<i64> = relations.iter().filter(above).map(|r| r.id).collect();
            if more.is_empty() {
                break;
            }
            keep[2].extend(more);
        }
        for w in ways {
            if keep[1].contains(&w.id) {
                keep[0].extend(&w.refs);
            }
        }
        let pick = |ids: Vec<i64>, keep: &HashSet<i64>| {
            ids.into_iter().filter(|i| keep.contains(i)).collect()
        };
        [
            pick(nodes.iter().map(|n| n.id).collect(), &keep[0]),
            pick(ways.iter().map(|w| w.id).collect(), &keep[1]),
            pick(relations.iter().map(|r| r.id).collect(), &keep[2]),
        ]
    }

    #[test]
    fn cuts_like_the_slow_way_and_alike_together_or_alone() {
        let folder = std::env::temp_dir().join(format!("osmcut-cut-{}", std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let world = world();
        let everything = Cut {
            output: folder.join("world"),
            bbox: "-180,-90,180,90".parse().unwrap(),
        };
        let input = &everything.output;
        save(
            &everything,
            &[],
            &world.0.iter().collect::<Vec<_>>(),
            &world.1.iter().collect::<Vec<_>>(),
            &world.2.iter().collect::<Vec<_>>(),
        )
        .unwrap();

        // Two overlap, one crosses the 0 meridian, one is empty, and one is the whole world.
        let boxes = [
            "1,1,2,2",
            "1.5,1.5,3,2.5",
            "-1,4,1,5",
            "50,50,51,51",
            "-180,-90,180,90",
        ];
        let cuts = |name: &str| -> Vec<Cut> {
            let one = |(i, b): (usize, &&str)| Cut {
                output: folder.join(format!("{name}-{i}")),
                bbox: b.parse().unwrap(),
            };
            boxes.iter().enumerate().map(one).collect()
        };
        let (together, alone) = (cuts("together"), cuts("alone"));
        cut(input, &together, 4).unwrap();
        for (t, a) in together.iter().zip(&alone) {
            cut(input, std::slice::from_ref(a), 3).unwrap();
            let bytes = std::fs::read(&t.output).unwrap();
            assert!(bytes == std::fs::read(&a.output).unwrap());

            let (nodes, ways, relations) = read(&t.output);
            let got: [Vec<i64>; 3] = [
                nodes.iter().map(|n| n.id).collect(),
                ways.iter().map(|w| w.id).collect(),
                relations.iter().map(|r| r.id).collect(),
            ];
            assert_eq!(got, expected(&t.bbox, &world));
        }
        assert!(cut(input, &cuts("missing/folder"), 2).is_err());
        let onto_itself = Cut {
            output: input.clone(),
            bbox: everything.bbox,
        };
        assert!(cut(input, &[onto_itself], 2).is_err());
        std::fs::remove_dir_all(&folder).unwrap();
    }
}
