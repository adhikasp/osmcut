//! Just enough protobuf to read and write the OSM PBF format.
use anyhow::{Result, bail};

#[derive(Clone, Copy)]
pub struct Reader<'a> {
    b: &'a [u8],
    p: usize,
}

pub enum Value<'a> {
    Int(u64),
    Bytes(&'a [u8]),
}

impl<'a> Value<'a> {
    pub fn int(&self) -> Result<u64> {
        match self {
            Value::Int(v) => Ok(*v),
            _ => bail!("expected a varint"),
        }
    }
    pub fn bytes(&self) -> Result<&'a [u8]> {
        match self {
            Value::Bytes(b) => Ok(b),
            _ => bail!("expected bytes"),
        }
    }
}

pub fn zigzag(v: u64) -> i64 {
    (v >> 1) as i64 ^ -((v & 1) as i64)
}

impl<'a> Reader<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Reader { b, p: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.p >= self.b.len()
    }

    #[inline(always)]
    pub fn varint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        let mut shift = 0;
        while let Some(&x) = self.b.get(self.p) {
            self.p += 1;
            v |= ((x & 0x7f) as u64) << shift;
            if x < 0x80 {
                return Ok(v);
            }
            shift += 7;
            if shift > 63 {
                bail!("varint is too long");
            }
        }
        bail!("varint runs past the end")
    }

    /// Next (field number, value), or None at the end of the message.
    #[inline]
    pub fn field(&mut self) -> Result<Option<(u32, Value<'a>)>> {
        if self.is_empty() {
            return Ok(None);
        }
        let key = self.varint()?;
        let v = match key & 7 {
            0 => Value::Int(self.varint()?),
            2 => {
                let n = self.varint()? as usize;
                Value::Bytes(self.take(n)?)
            }
            1 => Value::Bytes(self.take(8)?),
            5 => Value::Bytes(self.take(4)?),
            w => bail!("unknown wire type {w}"),
        };
        Ok(Some(((key >> 3) as u32, v)))
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        match self.p.checked_add(n).and_then(|e| self.b.get(self.p..e)) {
            Some(s) => {
                self.p += n;
                Ok(s)
            }
            None => bail!("field runs past the end"),
        }
    }
}

/// Decode a packed list of delta-coded signed ints into running totals.
pub fn deltas(b: &[u8], out: &mut Vec<i64>) -> Result<()> {
    out.clear();
    out.reserve(b.len());
    let mut r = Reader::new(b);
    let mut acc = 0i64;
    while !r.is_empty() {
        acc = acc.wrapping_add(zigzag(r.varint()?));
        out.push(acc);
    }
    Ok(())
}

pub fn uints(b: &[u8]) -> Result<Vec<u64>> {
    let mut out = Vec::with_capacity(b.len());
    let mut r = Reader::new(b);
    while !r.is_empty() {
        out.push(r.varint()?);
    }
    Ok(out)
}

pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub fn put_sint(out: &mut Vec<u8>, v: i64) {
    put_varint(out, ((v << 1) ^ (v >> 63)) as u64);
}

pub fn put_int(out: &mut Vec<u8>, field: u32, v: u64) {
    put_varint(out, (field as u64) << 3);
    put_varint(out, v);
}

pub fn put_bytes(out: &mut Vec<u8>, field: u32, b: &[u8]) {
    put_varint(out, (field as u64) << 3 | 2);
    put_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}
