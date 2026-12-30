//! One thread reads blobs in file order, many threads unpack and scan them.
use crate::block::NODE;
use crate::disk::{Access, Ahead, open, read_exact_at};
use crate::proto::{Reader, put_bytes, put_int};
use anyhow::{Context, Result, anyhow, bail};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, sync_channel};
use std::sync::{Condvar, Mutex};
use std::thread;

pub struct Blob {
    pub index: usize,
    pub offset: u64,
    /// Length in the file, header included.
    pub len: usize,
    pub header: bool,
    data: Vec<u8>,
}

fn read_blob(r: &mut impl Read, index: usize, offset: u64) -> Result<Option<Blob>> {
    let mut len = [0; 4];
    match r.read_exact(&mut len) {
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        other => other?,
    }
    let n = u32::from_be_bytes(len) as usize;
    if n > 64 << 10 {
        bail!("not an OSM PBF file (blob header of {n} bytes at {offset})");
    }
    let mut head = vec![0; n];
    r.read_exact(&mut head)?;
    let (mut size, mut kind) = (0usize, &b""[..]);
    let mut p = Reader::new(&head);
    while let Some((f, v)) = p.field()? {
        match f {
            1 => kind = v.bytes()?,
            3 => size = v.int()? as usize,
            _ => {}
        }
    }
    if size > 32 << 20 {
        bail!("blob of {size} bytes at {offset} is over the format's limit");
    }
    let mut data = Vec::with_capacity(size);
    r.take(size as u64).read_to_end(&mut data)?;
    if data.len() < size {
        bail!("file ends in the middle of a blob");
    }
    let blob = Blob {
        index,
        offset,
        len: 4 + n + size,
        header: kind == b"OSMHeader",
        data,
    };
    Ok(Some(blob))
}

pub fn unpack(blob: &Blob, out: &mut Vec<u8>, z: &mut libdeflater::Decompressor) -> Result<()> {
    let (mut raw_size, mut packed) = (0, None);
    let mut r = Reader::new(&blob.data);
    while let Some((f, v)) = r.field()? {
        match f {
            1 => {
                out.clear();
                out.extend_from_slice(v.bytes()?);
                return Ok(());
            }
            2 => raw_size = v.int()? as usize,
            3 => packed = Some(v.bytes()?),
            _ => bail!(
                "blob at {} is compressed with something other than zlib",
                blob.offset
            ),
        }
    }
    let packed = packed.context("blob without data")?;
    if raw_size > 64 << 20 {
        bail!(
            "blob at {} unpacks to {raw_size} bytes, over the format's limit",
            blob.offset
        );
    }
    out.resize(raw_size, 0);
    let n = z
        .zlib_decompress(packed, out)
        .map_err(|e| anyhow!("blob at {}: {e}", blob.offset))?;
    if n != raw_size {
        bail!("blob at {} is shorter than it says", blob.offset);
    }
    Ok(())
}

pub fn pack(kind: &str, data: &[u8]) -> Vec<u8> {
    let mut z = libdeflater::Compressor::new(libdeflater::CompressionLvl::new(6).unwrap());
    let mut packed = vec![0; z.zlib_compress_bound(data.len())];
    let n = z
        .zlib_compress(data, &mut packed)
        .expect("the buffer has the bound size");
    let mut blob = Vec::with_capacity(n + 16);
    put_int(&mut blob, 2, data.len() as u64);
    put_bytes(&mut blob, 3, &packed[..n]);
    let mut head = Vec::new();
    put_bytes(&mut head, 1, kind.as_bytes());
    put_int(&mut head, 3, blob.len() as u64);
    let mut out = (head.len() as u32).to_be_bytes().to_vec();
    out.extend(head);
    out.extend(blob);
    out
}

/// Makes ways wait for all earlier nodes, and relations for all earlier ways. Blobs are handed
/// out in file order, so whatever a thread waits for is already in another thread's hands.
#[derive(Default)]
pub struct Gate {
    busy: Mutex<BTreeMap<usize, u8>>,
    moved: Condvar,
}

impl Gate {
    pub fn wait(&self, index: usize, kind: u8) {
        let mut busy = self.busy.lock().unwrap();
        busy.insert(index, kind);
        self.moved.notify_all();
        while busy.range(..index).any(|(_, &k)| k < kind) {
            busy = self.moved.wait(busy).unwrap();
        }
    }
    fn enter(&self, index: usize) {
        self.busy.lock().unwrap().insert(index, NODE);
    }
    fn leave(&self, index: usize) {
        self.busy.lock().unwrap().remove(&index);
        self.moved.notify_all();
    }
}

/// Run `work` over all the blobs of the file on `threads` threads; returns each thread's state.
pub fn run<S: Send>(
    path: &Path,
    threads: usize,
    progress: impl Fn(u64) + Send,
    init: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, &Blob, &[u8], &Gate) -> Result<()> + Sync,
) -> Result<Vec<S>> {
    let file = Ahead::new(path)?;
    let gate = Gate::default();
    let (tx, rx) = sync_channel::<Blob>(threads * 16);
    let rx = Mutex::new(rx);
    let alive = AtomicUsize::new(threads);
    thread::scope(|scope| {
        let gate = &gate;
        let (rx, init, work, alive) = (&rx, &init, &work, &alive);
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(move || {
                    let r = worker(rx, gate, init, work);
                    alive.fetch_sub(1, Ordering::Relaxed);
                    if r.is_err() {
                        // Keep the reader from blocking on a full queue nobody empties.
                        while next(rx, gate).is_some_and(|b| {
                            gate.leave(b.index);
                            true
                        }) {}
                    }
                    r
                })
            })
            .collect();
        let read = read(file, progress, |b| {
            tx.send(b).is_ok() && alive.load(Ordering::Relaxed) == threads
        });
        drop(tx);
        let states: Result<Vec<S>> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        let states = states?;
        read?;
        Ok(states)
    })
}

fn next(rx: &Mutex<Receiver<Blob>>, gate: &Gate) -> Option<Blob> {
    let rx = rx.lock().unwrap();
    let blob = rx.recv().ok()?;
    gate.enter(blob.index); // still under the lock, so blobs enter in order
    Some(blob)
}

fn worker<S>(
    rx: &Mutex<Receiver<Blob>>,
    gate: &Gate,
    init: impl Fn() -> S,
    work: impl Fn(&mut S, &Blob, &[u8], &Gate) -> Result<()>,
) -> Result<S> {
    let mut state = init();
    let mut buf = Vec::new();
    let mut z = libdeflater::Decompressor::new();
    while let Some(blob) = next(rx, gate) {
        let r = unpack(&blob, &mut buf, &mut z).and_then(|()| work(&mut state, &blob, &buf, gate));
        gate.leave(blob.index);
        r.with_context(|| format!("in the blob at byte {}", blob.offset))?;
    }
    Ok(state)
}

fn read(mut file: Ahead, progress: impl Fn(u64), send: impl Fn(Blob) -> bool) -> Result<()> {
    let (mut index, mut offset) = (0, 0);
    while let Some(blob) = read_blob(&mut file, index, offset)? {
        (index, offset) = (index + 1, offset + blob.len as u64);
        if !send(blob) {
            break;
        }
        progress(offset);
    }
    Ok(())
}

/// Run `work` over just the blobs at these places (offset, length). Many are asked for at once,
/// so a hard disk can pick the shortest way between them.
pub fn visit<T: Send>(
    path: &Path,
    places: &[(u64, usize)],
    work: impl Fn(&[u8], &mut Vec<T>) -> Result<()> + Sync,
) -> Result<Vec<T>> {
    const AT_ONCE: usize = 32;
    let taken = AtomicUsize::new(0);
    let one = || {
        let file = open(path, Access::Random)?;
        let (mut out, mut raw, mut buf) = (Vec::new(), Vec::new(), Vec::new());
        let mut z = libdeflater::Decompressor::new();
        while let Some(&(offset, len)) = places.get(taken.fetch_add(1, Ordering::Relaxed)) {
            raw.resize(len, 0);
            read_exact_at(&file, &mut raw, offset)
                .map_err(anyhow::Error::from)
                .and_then(|()| read_blob(&mut &raw[..], 0, offset)?.context("indexed blob is gone"))
                .and_then(|blob| unpack(&blob, &mut buf, &mut z))
                .and_then(|()| work(&buf, &mut out))
                .with_context(|| format!("in the blob at byte {offset}"))?;
        }
        Ok(out)
    };
    thread::scope(|scope| {
        let threads: Vec<_> = (0..AT_ONCE.min(places.len()))
            .map(|_| scope.spawn(one))
            .collect();
        let all: Result<Vec<Vec<T>>> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        Ok(all?.into_iter().flatten().collect())
    })
}
