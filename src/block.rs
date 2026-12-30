//! Reading the contents of one decompressed PrimitiveBlock.
use crate::proto::{Reader, Value, deltas, uints, zigzag};
use anyhow::{Context, Result, bail};
use std::sync::Arc;

/// The element types, numbered as the format does and in the order they come in a file.
pub const NODE: u8 = 0;
pub const WAY: u8 = 1;
pub const RELATION: u8 = 2;

pub type Str = Arc<[u8]>;
pub type Tags = Vec<(Str, Str)>;

#[derive(Clone)]
pub struct Meta {
    pub version: i64,
    /// Seconds since 1970.
    pub time: i64,
    pub changeset: i64,
    pub uid: i64,
    pub user: Str,
}

pub struct Node {
    pub id: i64,
    /// Degrees times 10^7, the precision OSM itself stores.
    pub lat: i64,
    pub lon: i64,
    pub meta: Meta,
    pub tags: Tags,
}

pub struct Way {
    pub id: i64,
    pub meta: Meta,
    pub tags: Tags,
    pub refs: Vec<i64>,
}

pub struct Relation {
    pub id: i64,
    pub meta: Meta,
    pub tags: Tags,
    /// (type, id, role)
    pub members: Vec<(u8, i64, Str)>,
}

impl Relation {
    pub fn is_multipolygon(&self) -> bool {
        let kind = self.tags.iter().find(|(k, _)| &**k == b"type");
        kind.is_some_and(|(_, v)| &**v == b"multipolygon")
    }
}

pub struct Block<'a> {
    strings: &'a [u8],
    /// (element type, group bytes)
    pub groups: Vec<(u8, &'a [u8])>,
    granularity: i64,
    lat_offset: i64,
    lon_offset: i64,
    date_granularity: i64,
}

/// The string table, unpacked only for blocks that hold something we keep.
pub struct Strings<'a> {
    raw: Vec<&'a [u8]>,
    shared: Vec<Option<Str>>,
}

impl Strings<'_> {
    fn get(&mut self, i: u64) -> Result<Str> {
        let i = i as usize;
        let raw = *self.raw.get(i).context("string index out of range")?;
        Ok(self.shared[i].get_or_insert_with(|| raw.into()).clone())
    }

    fn tags(&mut self, keys: &[u64], vals: &[u64]) -> Result<Tags> {
        keys.iter()
            .zip(vals)
            .map(|(&k, &v)| Ok((self.get(k)?, self.get(v)?)))
            .collect()
    }
}

impl<'a> Block<'a> {
    pub fn parse(data: &'a [u8]) -> Result<Self> {
        let mut b = Block {
            strings: &[],
            groups: Vec::new(),
            granularity: 100,
            lat_offset: 0,
            lon_offset: 0,
            date_granularity: 1000,
        };
        let mut r = Reader::new(data);
        while let Some((f, v)) = r.field()? {
            match f {
                1 => b.strings = v.bytes()?,
                2 => {
                    let g = v.bytes()?;
                    if let Some((kind, _)) = Reader::new(g).field()? {
                        match kind {
                            1 | 2 => b.groups.push((NODE, g)),
                            3 => b.groups.push((WAY, g)),
                            4 => b.groups.push((RELATION, g)),
                            _ => {}
                        }
                    }
                }
                17 => b.granularity = v.int()? as i64,
                18 => b.date_granularity = v.int()? as i64,
                19 => b.lat_offset = v.int()? as i64,
                20 => b.lon_offset = v.int()? as i64,
                _ => {}
            }
        }
        Ok(b)
    }

    pub fn strings(&self) -> Result<Strings<'a>> {
        let mut raw = Vec::new();
        let mut r = Reader::new(self.strings);
        while let Some((_, v)) = r.field()? {
            raw.push(v.bytes()?);
        }
        Ok(Strings {
            shared: vec![None; raw.len()],
            raw,
        })
    }

    /// The lowest id in the block; ids rise through a sorted file, so this is enough of an index.
    pub fn first_id(&self) -> Result<i64> {
        let Some(&(_, g)) = self.groups.first() else {
            return Ok(i64::MAX);
        };
        let mut r = Reader::new(g);
        let Some((kind, v)) = r.field()? else {
            return Ok(i64::MAX);
        };
        let mut r = Reader::new(v.bytes()?);
        while let Some((f, v)) = r.field()? {
            if f == 1 {
                return Ok(match kind {
                    1 => zigzag(v.int()?),
                    2 => zigzag(Reader::new(v.bytes()?).varint()?),
                    _ => v.int()? as i64,
                });
            }
        }
        bail!("element without an id")
    }

    fn info(&self, b: &[u8], strings: &mut Strings) -> Result<Meta> {
        let mut m = Meta {
            version: 0,
            time: 0,
            changeset: 0,
            uid: 0,
            user: strings.get(0)?,
        };
        let mut r = Reader::new(b);
        while let Some((f, v)) = r.field()? {
            match f {
                1 => m.version = v.int()? as i64,
                2 => m.time = v.int()? as i64 * self.date_granularity / 1000,
                3 => m.changeset = v.int()? as i64,
                4 => m.uid = v.int()? as i64,
                5 => m.user = strings.get(v.int()?)?,
                _ => {}
            }
        }
        Ok(m)
    }

    /// Hand every node in the group that passes `keep(id, lat, lon)` to `out`. `possible` gets the
    /// latitudes first, so a group with none in range is dropped before its ids are even decoded.
    pub fn nodes(
        &self,
        group: &[u8],
        scratch: &mut [Vec<i64>; 3],
        possible: impl Fn(i64) -> bool,
        keep: impl Fn(i64, i64, i64) -> bool,
        out: &mut Vec<Node>,
    ) -> Result<()> {
        let mut r = Reader::new(group);
        while let Some((kind, v)) = r.field()? {
            match kind {
                2 => self.dense(v.bytes()?, scratch, &possible, &keep, out)?,
                1 => self.plain_node(v.bytes()?, &keep, out)?,
                _ => {}
            }
        }
        Ok(())
    }

    fn degrees(&self, offset: i64, v: i64) -> i64 {
        (offset + self.granularity * v) / 100
    }

    fn dense(
        &self,
        b: &[u8],
        [ids, lats, lons]: &mut [Vec<i64>; 3],
        possible: impl Fn(i64) -> bool,
        keep: impl Fn(i64, i64, i64) -> bool,
        out: &mut Vec<Node>,
    ) -> Result<()> {
        let (mut id, mut info, mut lat, mut lon, mut kv) =
            (&b[..0], &b[..0], &b[..0], &b[..0], &b[..0]);
        let mut r = Reader::new(b);
        while let Some((f, v)) = r.field()? {
            match f {
                1 => id = v.bytes()?,
                5 => info = v.bytes()?,
                8 => lat = v.bytes()?,
                9 => lon = v.bytes()?,
                10 => kv = v.bytes()?,
                _ => {}
            }
        }
        deltas(lat, lats)?;
        if !lats
            .iter()
            .any(|&l| possible(self.degrees(self.lat_offset, l)))
        {
            return Ok(());
        }
        deltas(lon, lons)?;
        deltas(id, ids)?;
        if ids.len() != lats.len() || ids.len() != lons.len() {
            bail!("dense node columns differ in length");
        }
        let hits: Vec<(usize, i64, i64)> = (0..ids.len())
            .filter_map(|i| {
                let lat = self.degrees(self.lat_offset, lats[i]);
                let lon = self.degrees(self.lon_offset, lons[i]);
                keep(ids[i], lat, lon).then_some((i, lat, lon))
            })
            .collect();
        if hits.is_empty() {
            return Ok(());
        }

        let mut strings = self.strings()?;
        let mut cols: [Vec<i64>; 5] = Default::default();
        let mut r = Reader::new(info);
        while let Some((f, v)) = r.field()? {
            match f {
                1 => cols[0] = uints(v.bytes()?)?.into_iter().map(|v| v as i64).collect(),
                2..=5 => deltas(v.bytes()?, &mut cols[f as usize - 1])?,
                _ => {}
            }
        }
        let col = |c: usize, i: usize| cols[c].get(i).copied().unwrap_or(0);
        // Tags are key, value, key, value, 0 for each node in turn.
        let kv = uints(kv)?;
        let mut at = 0;
        let mut node = 0;
        for (i, lat, lon) in hits {
            let mut tags = Tags::new();
            while node <= i && at < kv.len() {
                if kv[at] == 0 {
                    at += 1;
                    node += 1;
                    continue;
                }
                if node == i {
                    let val = *kv.get(at + 1).context("tag without a value")?;
                    tags.push((strings.get(kv[at])?, strings.get(val)?));
                }
                at += 2;
            }
            let meta = Meta {
                version: col(0, i),
                time: col(1, i) * self.date_granularity / 1000,
                changeset: col(2, i),
                uid: col(3, i),
                user: strings.get(col(4, i) as u64)?,
            };
            out.push(Node {
                id: ids[i],
                lat,
                lon,
                meta,
                tags,
            });
        }
        Ok(())
    }

    fn plain_node(
        &self,
        b: &[u8],
        keep: impl Fn(i64, i64, i64) -> bool,
        out: &mut Vec<Node>,
    ) -> Result<()> {
        let e = Element::parse(b)?;
        let mut r = Reader::new(b);
        let (mut lat, mut lon) = (0, 0);
        while let Some((f, v)) = r.field()? {
            match f {
                8 => lat = zigzag(v.int()?),
                9 => lon = zigzag(v.int()?),
                _ => {}
            }
        }
        let (lat, lon) = (
            self.degrees(self.lat_offset, lat),
            self.degrees(self.lon_offset, lon),
        );
        let id = zigzag(e.id as u64);
        if keep(id, lat, lon) {
            let mut strings = self.strings()?;
            let (meta, tags) = e.details(self, &mut strings)?;
            out.push(Node {
                id,
                lat,
                lon,
                meta,
                tags,
            });
        }
        Ok(())
    }

    /// Hand every way that passes `keep(id, refs)` to `out`.
    pub fn ways(
        &self,
        group: &[u8],
        refs: &mut Vec<i64>,
        keep: impl Fn(i64, &[i64]) -> bool,
        out: &mut Vec<Way>,
    ) -> Result<()> {
        let mut strings = None;
        let mut r = Reader::new(group);
        while let Some((_, v)) = r.field()? {
            let e = Element::parse(v.bytes()?)?;
            deltas(e.f8, refs)?;
            if keep(e.id, refs) {
                let strings = match &mut strings {
                    Some(s) => s,
                    none => none.insert(self.strings()?),
                };
                let (meta, tags) = e.details(self, strings)?;
                out.push(Way {
                    id: e.id,
                    meta,
                    tags,
                    refs: refs.clone(),
                });
            }
        }
        Ok(())
    }

    /// Hand every relation that passes `keep(id, members)` to `out`; members are (type, id).
    pub fn relations(
        &self,
        group: &[u8],
        mut keep: impl FnMut(i64, &[(u8, i64)]) -> bool,
        out: &mut Vec<Relation>,
    ) -> Result<()> {
        let mut strings = None;
        let mut ids = Vec::new();
        let mut r = Reader::new(group);
        while let Some((_, v)) = r.field()? {
            let e = Element::parse(v.bytes()?)?;
            deltas(e.f9, &mut ids)?;
            let types = uints(e.f10)?;
            if types.len() != ids.len() {
                bail!("relation {} has mismatched members", e.id);
            }
            let members: Vec<(u8, i64)> = types
                .iter()
                .zip(&ids)
                .map(|(&t, &i)| (t as u8, i))
                .collect();
            if keep(e.id, &members) {
                let strings = match &mut strings {
                    Some(s) => s,
                    none => none.insert(self.strings()?),
                };
                let (meta, tags) = e.details(self, strings)?;
                let roles = uints(e.f8)?;
                let members = members
                    .into_iter()
                    .zip(roles)
                    .map(|((t, i), role)| Ok((t, i, strings.get(role)?)))
                    .collect::<Result<_>>()?;
                out.push(Relation {
                    id: e.id,
                    meta,
                    tags,
                    members,
                });
            }
        }
        Ok(())
    }
}

/// The raw fields nodes, ways and relations share. What 8, 9 and 10 hold depends on the type.
#[derive(Default)]
struct Element<'a> {
    id: i64,
    keys: &'a [u8],
    vals: &'a [u8],
    info: &'a [u8],
    f8: &'a [u8],
    f9: &'a [u8],
    f10: &'a [u8],
}

impl<'a> Element<'a> {
    #[inline]
    fn parse(b: &'a [u8]) -> Result<Self> {
        let mut e = Element::default();
        let mut r = Reader::new(b);
        while let Some((f, v)) = r.field()? {
            match (f, v) {
                (1, v) => e.id = v.int()? as i64,
                (2, v) => e.keys = v.bytes()?,
                (3, v) => e.vals = v.bytes()?,
                (4, v) => e.info = v.bytes()?,
                (8, Value::Bytes(b)) => e.f8 = b,
                (9, Value::Bytes(b)) => e.f9 = b,
                (10, Value::Bytes(b)) => e.f10 = b,
                _ => {}
            }
        }
        Ok(e)
    }

    fn details(&self, block: &Block, strings: &mut Strings) -> Result<(Meta, Tags)> {
        let meta = block.info(self.info, strings)?;
        Ok((meta, strings.tags(&uints(self.keys)?, &uints(self.vals)?)?))
    }
}
