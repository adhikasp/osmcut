//! Reading that keeps the disk busy: the next requests are always queued before the last one is used.
use anyhow::{Context, Result};
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread;

/// Direct reads must start, end and land in memory on multiples of this.
const ALIGN: usize = 4096;
const CHUNK: usize = 8 << 20;
/// Requests at the disk at once, and chunks each of those threads may be ahead.
const READERS: usize = 2;
const AHEAD: usize = 4;

#[derive(Clone, Copy)]
pub enum Access {
    /// Past the system's cache, which can't hold a planet anyway and costs a copy.
    Direct,
    Random,
}

pub fn open(path: &Path, access: Access) -> Result<File> {
    let mut o = File::options();
    o.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        o.custom_flags(match access {
            Access::Direct => 0x2000_0000, // FILE_FLAG_NO_BUFFERING
            Access::Random => 0x1000_0000, // FILE_FLAG_RANDOM_ACCESS
        });
    }
    #[cfg(not(windows))]
    let _ = access;
    o.open(path)
        .with_context(|| format!("cannot open {}", path.display()))
}

fn read_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<usize> {
    #[cfg(windows)]
    return std::os::windows::fs::FileExt::seek_read(file, buf, at);
    #[cfg(unix)]
    return std::os::unix::fs::FileExt::read_at(file, buf, at);
}

pub fn read_exact_at(file: &File, mut buf: &mut [u8], mut at: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match read_at(file, buf, at) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => (buf, at) = (&mut buf[n..], at + n as u64),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

struct Chunk {
    memory: Vec<u8>,
    start: usize,
    len: usize,
}

impl Chunk {
    fn new() -> Self {
        let memory = vec![0; CHUNK + ALIGN];
        let start = memory.as_ptr().align_offset(ALIGN);
        Chunk {
            memory,
            start,
            len: 0,
        }
    }
    fn fill(&mut self, file: &File, at: u64, size: u64) -> io::Result<()> {
        let want = (size - at).min(CHUNK as u64) as usize;
        self.len = 0;
        while self.len < want {
            let to = &mut self.memory[self.start + self.len..self.start + CHUNK];
            match read_at(file, to, at + self.len as u64) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => self.len += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        self.len = want; // the file may have grown since
        Ok(())
    }
}

/// The whole file from the start, read by a few threads that take turns.
pub struct Ahead {
    lanes: Vec<(Receiver<io::Result<Chunk>>, Sender<Chunk>)>,
    turn: usize,
    now: Option<Chunk>,
    used: usize,
}

impl Ahead {
    pub fn new(path: &Path) -> Result<Self> {
        let mut lanes = Vec::new();
        for lane in 0..READERS {
            // Windows runs one request at a time per handle, so each thread has its own.
            let file = open(path, Access::Direct)?;
            let size = file.metadata()?.len();
            let (full_tx, full_rx) = channel();
            let (free_tx, free_rx) = channel::<Chunk>();
            for _ in 0..AHEAD {
                free_tx.send(Chunk::new()).unwrap();
            }
            // Ends by itself when the file does, or when `Ahead` is dropped.
            thread::spawn(move || {
                let places = (lane as u64..).step_by(READERS).map(|i| i * CHUNK as u64);
                for at in places.take_while(|&at| at < size) {
                    let Ok(mut chunk) = free_rx.recv() else {
                        return;
                    };
                    let r = chunk.fill(&file, at, size).map(|()| chunk);
                    let failed = r.is_err();
                    if full_tx.send(r).is_err() || failed {
                        return;
                    }
                }
            });
            lanes.push((full_rx, free_tx));
        }
        Ok(Ahead {
            lanes,
            turn: 0,
            now: None,
            used: 0,
        })
    }
}

impl Read for Ahead {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.now.as_ref().is_none_or(|c| self.used == c.len) {
            if let Some(done) = self.now.take() {
                let _ = self.lanes[self.turn].1.send(done);
                self.turn = (self.turn + 1) % self.lanes.len();
            }
            let Ok(next) = self.lanes[self.turn].0.recv() else {
                return Ok(0); // that thread reached the end
            };
            (self.now, self.used) = (Some(next?), 0);
        }
        let c = self.now.as_ref().unwrap();
        let n = out.len().min(c.len - self.used);
        let from = c.start + self.used;
        out[..n].copy_from_slice(&c.memory[from..from + n]);
        self.used += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gives_back_the_file() {
        let path = std::env::temp_dir().join(format!("osmcut-ahead-{}", std::process::id()));
        for size in [0, 1, CHUNK - 1, CHUNK, 2 * CHUNK, 9 * CHUNK + 12345] {
            let data: Vec<u8> = (0..size).map(|i| (i * 7 + i / 4099) as u8).collect();
            std::fs::write(&path, &data).unwrap();
            let mut got = Vec::new();
            Ahead::new(&path).unwrap().read_to_end(&mut got).unwrap();
            assert!(got == data, "{size} bytes");
        }
        std::fs::remove_file(&path).unwrap();
    }
}
