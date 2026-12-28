//! Join state: per-partition active windows, group hash tables and emitted rows.
//!
//! The observable semantics match the original engine exactly: duplicate and
//! late handling, watermark advancement, window assignment and close order are
//! preserved. The data structures only remove overhead that was never part of
//! the specification: windows are kept in a tiny sorted vector per partition
//! and groups in an open-addressed table with a cheap multiplicative hash.

use std::sync::Arc;

use crate::event::Event;

/// Initial watermark used by the original engine ("a very small number").
pub const INITIAL_WATERMARK: i64 = i64::MIN / 4;

/// Number of rows per frozen output chunk. Chunks are shared with the
/// checkpoint writer through `Arc`, so a checkpoint snapshot is O(chunks).
pub const ROW_CHUNK: usize = 4096;

/// Accumulated counters for one key inside one (window, partition).
#[derive(Clone, Copy, Debug)]
pub struct Group {
    pub os: u64,
    pub oc: u64,
    pub pc: u64,
    pub oa: i64,
    pub pa: i64,
}

impl Group {
    #[inline]
    fn empty() -> Group {
        Group {
            os: u64::MAX,
            oc: 0,
            pc: 0,
            oa: 0,
            pa: 0,
        }
    }
}

/// One matched output row.
#[derive(Clone, Copy, Debug)]
pub struct OutRow {
    pub w: u64,
    pub k: u64,
    pub p: u32,
    pub os: u64,
    pub oc: u64,
    pub pc: u64,
    pub oa: i64,
    pub pa: i64,
}

/// Open-addressed map from join key to group.
///
/// Entries are also kept densely in insertion order so closing a window can
/// scan them without touching empty slots. The index stores `dense_index + 1`
/// (`0` marks an empty slot) and is rebuilt on growth.
#[derive(Clone, Default)]
pub struct GroupMap {
    entries: Vec<(u64, Group)>,
    index: Vec<u32>,
    mask: usize,
}

#[inline]
fn hash_key(key: u64) -> u64 {
    let mut x = key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 29;
    x
}

impl GroupMap {
    pub fn new() -> GroupMap {
        GroupMap::default()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn entries(&self) -> &[(u64, Group)] {
        &self.entries
    }

    fn build_index(entries: &[(u64, Group)]) -> (Vec<u32>, usize) {
        let mut cap = 8usize;
        while entries.len() * 10 >= cap * 7 {
            cap *= 2;
        }
        let mask = cap - 1;
        let mut index = vec![0u32; cap];
        for (i, (key, _)) in entries.iter().enumerate() {
            let mut slot = (hash_key(*key) as usize) & mask;
            while index[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            index[slot] = (i as u32) + 1;
        }
        (index, mask)
    }

    /// Rebuild a map from decoded entries (used when loading a checkpoint).
    pub fn from_entries(entries: Vec<(u64, Group)>) -> GroupMap {
        let (index, mask) = Self::build_index(&entries);
        GroupMap {
            entries,
            index,
            mask,
        }
    }

    fn grow(&mut self) {
        let (index, mask) = Self::build_index(&self.entries);
        self.index = index;
        self.mask = mask;
    }

    /// Return the group for `key`, inserting an empty group when absent.
    #[inline]
    pub fn entry_mut(&mut self, key: u64) -> &mut Group {
        if self.index.is_empty() {
            self.grow();
        }
        loop {
            let mask = self.mask;
            let mut slot = (hash_key(key) as usize) & mask;
            loop {
                let found = self.index[slot];
                if found == 0 {
                    if self.entries.len() * 10 < self.index.len() * 7 {
                        let idx = self.entries.len();
                        self.entries.push((key, Group::empty()));
                        self.index[slot] = (idx as u32) + 1;
                        return &mut self.entries[idx].1;
                    }
                    break;
                }
                let idx = (found - 1) as usize;
                if self.entries[idx].0 == key {
                    return &mut self.entries[idx].1;
                }
                slot = (slot + 1) & mask;
            }
            self.grow();
        }
    }
}

/// Cumulative counters reported in the metrics file.
#[derive(Clone, Copy, Default)]
pub struct Counters {
    pub duplicates: u64,
    pub late_dropped: u64,
    pub join_rows: u64,
    pub unmatched_orders: u64,
    pub unmatched_payments: u64,
    pub events_read: u64,
    pub checkpoints: u64,
}

/// Everything that has to survive a checkpoint except the emitted rows.
#[derive(Clone)]
pub struct EngineState {
    pub partitions: usize,
    pub window_ms: u64,
    pub lateness: i64,
    /// Per partition: active windows sorted by window end `w`.
    pub active: Vec<Vec<(u64, GroupMap)>>,
    pub wm: Vec<i64>,
    pub last_seq: Vec<u64>,
    pub late_by: Vec<u64>,
    pub ctr: Counters,
}

impl EngineState {
    pub fn new(partitions: usize, window_ms: u64, lateness: i64) -> EngineState {
        EngineState {
            partitions,
            window_ms,
            lateness,
            active: vec![Vec::new(); partitions],
            wm: vec![INITIAL_WATERMARK; partitions],
            last_seq: vec![0; partitions],
            late_by: vec![0; partitions],
            ctr: Counters::default(),
        }
    }

    /// Apply one event. Returns `true` when the event was accepted (neither
    /// duplicate nor late), which is exactly when a latency sample is taken.
    #[inline]
    pub fn apply(&mut self, ev: &Event, emitted: &mut Emitted) -> Result<bool, String> {
        self.ctr.events_read += 1;
        let p = ev.p as usize;
        if p >= self.partitions {
            return Err(format!("partition {} out of range", ev.p));
        }
        // `last_seq` stores the last accepted sequence plus one; zero means
        // that only the implicit baseline entry exists.
        if ev.q < self.last_seq[p] {
            self.ctr.duplicates += 1;
            return Ok(false);
        }
        self.last_seq[p] = ev.q.saturating_add(1);
        if ev.t < self.wm[p] {
            self.ctr.late_dropped += 1;
            self.late_by[p] += 1;
            return Ok(false);
        }
        let candidate = ev.t.saturating_sub(self.lateness);
        if candidate > self.wm[p] {
            self.wm[p] = candidate;
        }
        let t = ev.t.max(0) as u64;
        let w = (t / self.window_ms)
            .wrapping_add(1)
            .wrapping_mul(self.window_ms);
        self.insert_group(ev.p, w, ev);
        let watermark = self.wm[p];
        if watermark >= 0 {
            self.close_up_to(ev.p, watermark as u64, emitted);
        }
        Ok(true)
    }

    #[inline]
    fn insert_group(&mut self, p: u32, w: u64, ev: &Event) {
        let windows = &mut self.active[p as usize];
        let pos = match windows.binary_search_by_key(&w, |entry| entry.0) {
            Ok(i) => i,
            Err(i) => {
                windows.insert(i, (w, GroupMap::new()));
                i
            }
        };
        let group = windows[pos].1.entry_mut(ev.k);
        if ev.side == 0 {
            group.oc += 1;
            group.oa = group.oa.wrapping_add(ev.a);
            if ev.q < group.os {
                group.os = ev.q;
            }
        } else {
            group.pc += 1;
            group.pa = group.pa.wrapping_add(ev.a);
        }
    }

    /// Close every active window of partition `p` with `w <= up_to`.
    #[inline]
    fn close_up_to(&mut self, p: u32, up_to: u64, emitted: &mut Emitted) {
        let idx = p as usize;
        let mut windows = std::mem::take(&mut self.active[idx]);
        let count = windows.partition_point(|entry| entry.0 <= up_to);
        if count > 0 {
            for (w, map) in windows.drain(..count) {
                self.emit_window(p, w, &map, emitted);
            }
        }
        self.active[idx] = windows;
    }

    fn emit_window(&mut self, p: u32, w: u64, map: &GroupMap, emitted: &mut Emitted) {
        for (k, g) in map.entries() {
            if g.oc > 0 && g.pc > 0 {
                emitted.push(OutRow {
                    w,
                    k: *k,
                    p,
                    os: g.os,
                    oc: g.oc,
                    pc: g.pc,
                    oa: g.oa,
                    pa: g.pa,
                });
                self.ctr.join_rows += 1;
            } else if g.oc > 0 {
                self.ctr.unmatched_orders += 1;
            } else if g.pc > 0 {
                self.ctr.unmatched_payments += 1;
            }
        }
    }

    /// Close every remaining window at end of input.
    pub fn close_all(&mut self, emitted: &mut Emitted) {
        for p in 0..self.partitions {
            let windows = std::mem::take(&mut self.active[p]);
            for (w, map) in windows {
                self.emit_window(p as u32, w, &map, emitted);
            }
        }
    }
}

/// Emitted rows stored in immutable fixed-size chunks.
///
/// Appending only ever touches the tail chunk. A checkpoint freezes the tail
/// into an `Arc` chunk and snapshots the list of chunk pointers, which keeps
/// the processing-path pause independent of the number of rows emitted so far.
pub struct Emitted {
    chunks: Vec<Arc<Vec<OutRow>>>,
    tail: Vec<OutRow>,
    len: u64,
}

impl Emitted {
    pub fn new() -> Emitted {
        Emitted {
            chunks: Vec::new(),
            tail: Vec::with_capacity(ROW_CHUNK),
            len: 0,
        }
    }

    #[inline]
    pub fn push(&mut self, row: OutRow) {
        self.tail.push(row);
        self.len += 1;
        if self.tail.len() == ROW_CHUNK {
            let full = std::mem::replace(&mut self.tail, Vec::with_capacity(ROW_CHUNK));
            self.chunks.push(Arc::new(full));
        }
    }

    /// Freeze the tail and return a shared snapshot of all rows so far.
    pub fn snapshot(&mut self) -> (Vec<Arc<Vec<OutRow>>>, u64) {
        if !self.tail.is_empty() {
            let full = std::mem::replace(&mut self.tail, Vec::with_capacity(ROW_CHUNK));
            self.chunks.push(Arc::new(full));
        }
        (self.chunks.clone(), self.len)
    }

    /// Flatten all rows into one vector (used for the final sort and output).
    pub fn take_rows(mut self) -> Vec<OutRow> {
        if !self.tail.is_empty() {
            let full = std::mem::take(&mut self.tail);
            self.chunks.push(Arc::new(full));
        }
        let mut rows: Vec<OutRow> = Vec::with_capacity(self.len as usize);
        for chunk in &self.chunks {
            rows.extend_from_slice(chunk);
        }
        rows
    }
}
