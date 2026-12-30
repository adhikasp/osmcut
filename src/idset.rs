//! A set of OSM ids as a paged bitmap: tiny when the ids are few, and safe to fill from many threads.
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

type Page = Box<[AtomicU64]>;
const PAGE_BITS: u32 = 16;
/// Room for ids up to 2^36 (node ids were near 2^34 in 2026).
const PAGES: usize = 1 << (36 - PAGE_BITS);

pub struct IdSet(Vec<OnceLock<Page>>);

impl IdSet {
    pub fn new() -> Self {
        IdSet((0..PAGES).map(|_| OnceLock::new()).collect())
    }

    pub fn insert(&self, id: i64) {
        let id = id as u64;
        let page = self
            .0
            .get((id >> PAGE_BITS) as usize)
            .expect("ids below 0 or above 2^36 are not supported")
            .get_or_init(|| (0..1024).map(|_| AtomicU64::new(0)).collect());
        let bit = 1u64 << (id & 63);
        page[(id >> 6 & 1023) as usize].fetch_or(bit, Relaxed);
    }

    #[inline(always)]
    pub fn contains(&self, id: i64) -> bool {
        let id = id as u64;
        match self.0.get((id >> PAGE_BITS) as usize).and_then(|p| p.get()) {
            Some(page) => page[(id >> 6 & 1023) as usize].load(Relaxed) >> (id & 63) & 1 == 1,
            None => false,
        }
    }
}
