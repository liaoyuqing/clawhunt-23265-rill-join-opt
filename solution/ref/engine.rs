//! Optimised Rill engine (reference solution).
//!
//! Design:
//! * one reader thread parses canonical event lines into compact binary events and
//!   dispatches partition-local batches over bounded credit channels;
//! * one worker thread per partition owns sharded hash maps (fast hasher, 16 key
//!   shards per open window); windows close from the front of a BTreeMap as the
//!   partition watermark advances;
//! * checkpoints are incremental: each worker hands its dirty keys, newly emitted
//!   rows and closed windows to a writer thread at an epoch fence, then immediately
//!   resumes. The writer appends delta frames, fsyncs, and atomically updates the
//!   manifest. A worker pause only covers the fence swap, never disk I/O.
//! * on start, committed frames are replayed from the log and the file is truncated
//!   back to the last valid frame before appending new epochs.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasherDefault, Hasher};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::time::Instant;

pub struct RunOpts {
    pub input: String,
    pub output: String,
    pub metrics: String,
    pub partitions: u32,
    pub window_ms: i64,
    pub lateness_ms: i64,
    pub checkpoint_dir: Option<String>,
    pub checkpoint_every: u64,
}

const SHARDS: usize = 16;
const BATCH: usize = 256;
const QUEUE_BATCHES: usize = 4;

#[derive(Clone, Copy)]
struct Event {
    side: u8,
    p: u32,
    q: u64,
    t: i64,
    k: u64,
    a: i64,
    read_ns: u64,
    sample: bool,
}

#[derive(Clone, Copy)]
struct Group {
    os: u64,
    oc: u64,
    pc: u64,
    oa: i64,
    pa: i64,
}

#[derive(Clone, Copy)]
struct OutRow {
    w: u64,
    k: u64,
    p: u32,
    os: u64,
    oc: u64,
    pc: u64,
    oa: i64,
    pa: i64,
}

#[derive(Default)]
struct FxHasher {
    hash: u64,
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.hash;
        for b in bytes {
            h = (h ^ (*b as u64)).wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.hash = h;
    }
    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.hash = (self.hash ^ i).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}

type FxBuild = BuildHasherDefault<FxHasher>;
type FxMap = HashMap<u64, Group, FxBuild>;

#[inline]
fn shard_of(k: u64) -> usize {
    let mut z = k.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    (z as usize) & (SHARDS - 1)
}

struct WindowState {
    shards: Vec<FxMap>,
    dirty: Vec<Vec<u64>>,
}

impl WindowState {
    fn new() -> WindowState {
        let mut shards = Vec::with_capacity(SHARDS);
        let mut dirty = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            shards.push(FxMap::default());
            dirty.push(Vec::new());
        }
        WindowState { shards, dirty }
    }
}

struct WorkerState {
    partition: u32,
    windows: BTreeMap<u64, WindowState>,
    wm: i64,
    last_seq: u64,
    duplicates: u64,
    late_dropped: u64,
    join_rows: u64,
    unmatched_orders: u64,
    unmatched_payments: u64,
}

impl WorkerState {
    fn new(partition: u32) -> WorkerState {
        WorkerState {
            partition,
            windows: BTreeMap::new(),
            wm: i64::MIN / 4,
            last_seq: 0,
            duplicates: 0,
            late_dropped: 0,
            join_rows: 0,
            unmatched_orders: 0,
            unmatched_payments: 0,
        }
    }
}

enum Cmd {
    Batch(Vec<Event>),
    Fence { epoch: u64, offset: u64 },
    Eof,
}

struct Frame {
    epoch: u64,
    partition: u32,
    offset: u64,
    wm: i64,
    last_seq: u64,
    duplicates: u64,
    late_dropped: u64,
    join_rows: u64,
    unmatched_orders: u64,
    unmatched_payments: u64,
    groups: Vec<(u64, u64, Group)>,
    removed: Vec<u64>,
    emitted: Vec<OutRow>,
}

struct WorkerStats {
    lat_samples: Vec<u32>,
    pauses_us: Vec<u64>,
    duplicates: u64,
    late_dropped: u64,
    join_rows: u64,
    unmatched_orders: u64,
    unmatched_payments: u64,
}

struct Restored {
    workers: Vec<WorkerState>,
    rows: Vec<OutRow>,
    offset: u64,
    epoch: u64,
}

/// Parse the canonical line emitted by `rill gen`. Falls back to None on any
/// deviation so the caller can report a hard error instead of guessing.
#[inline]
fn read_u64(b: &[u8], i: &mut usize) -> Option<u64> {
    let start = *i;
    let mut v: u64 = 0;
    while *i < b.len() {
        let c = b[*i];
        if c.is_ascii_digit() {
            v = v.wrapping_mul(10).wrapping_add((c - b'0') as u64);
            *i += 1;
        } else {
            break;
        }
    }
    if *i == start {
        None
    } else {
        Some(v)
    }
}

#[inline]
fn read_i64(b: &[u8], i: &mut usize) -> Option<i64> {
    let mut neg = false;
    if *i < b.len() && b[*i] == b'-' {
        neg = true;
        *i += 1;
    }
    let v = read_u64(b, i)? as i64;
    Some(if neg { -v } else { v })
}

#[inline]
fn parse_fast(b: &[u8], read_ns: u64, sample: bool) -> Option<Event> {
    if b.len() < 40 || b[0] != b'{' {
        return None;
    }
    let side = match b[6] {
        b'o' => 0u8,
        b'p' => 1u8,
        _ => return None,
    };
    let mut i = 13usize;
    let p = read_u64(b, &mut i)? as u32;
    if b.get(i) != Some(&b',') {
        return None;
    }
    i += 5;
    let q = read_u64(b, &mut i)?;
    if b.get(i) != Some(&b',') {
        return None;
    }
    i += 5;
    let t = read_i64(b, &mut i)?;
    if b.get(i) != Some(&b',') {
        return None;
    }
    i += 5;
    let k = read_u64(b, &mut i)?;
    if b.get(i) != Some(&b',') {
        return None;
    }
    i += 5;
    let a = read_i64(b, &mut i)?;
    if b.get(i) != Some(&b'}') {
        return None;
    }
    Some(Event {
        side,
        p,
        q,
        t,
        k,
        a,
        read_ns,
        sample,
    })
}

fn reader_loop(
    input: String,
    start_offset: u64,
    ckpt_every: u64,
    mut epoch: u64,
    cmd_txs: Vec<SyncSender<Cmd>>,
    partitions: usize,
    start: Instant,
) -> Result<u64, String> {
    let file = File::open(&input).map_err(|e| format!("open input: {e}"))?;
    let mut reader = BufReader::with_capacity(4 << 20, file);
    let mut line: Vec<u8> = Vec::with_capacity(256);
    let mut lines_read: u64 = 0;
    let mut index: u64 = 0;
    let mut batches: Vec<Vec<Event>> = (0..partitions).map(|_| Vec::with_capacity(BATCH)).collect();
    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("read input: {e}"))?;
        if n == 0 {
            break;
        }
        let mut trimmed = line.as_slice();
        while let Some(last) = trimmed.last() {
            if *last == b'\n' || *last == b'\r' {
                trimmed = &trimmed[..trimmed.len() - 1];
            } else {
                break;
            }
        }
        if trimmed.is_empty() {
            continue;
        }
        if lines_read < start_offset {
            lines_read += 1;
            index += 1;
            continue;
        }
        let read_ns = start.elapsed().as_nanos() as u64;
        let ev = match parse_fast(trimmed, read_ns, index % 16 == 0) {
            Some(ev) => ev,
            None => {
                eprintln!("bad event line at input line {}", lines_read + 1);
                std::process::exit(2);
            }
        };
        index += 1;
        let p = ev.p as usize;
        if p >= partitions {
            eprintln!("partition out of range at input line {}", lines_read + 1);
            std::process::exit(2);
        }
        batches[p].push(ev);
        if batches[p].len() >= BATCH {
            let batch = std::mem::replace(&mut batches[p], Vec::with_capacity(BATCH));
            if cmd_txs[p].send(Cmd::Batch(batch)).is_err() {
                return Ok(lines_read);
            }
        }
        lines_read += 1;
        if ckpt_every > 0 && lines_read % ckpt_every == 0 {
            for (p, batch) in batches.iter_mut().enumerate() {
                if !batch.is_empty() {
                    let b = std::mem::replace(batch, Vec::with_capacity(BATCH));
                    if cmd_txs[p].send(Cmd::Batch(b)).is_err() {
                        return Ok(lines_read);
                    }
                }
            }
            epoch += 1;
            for tx in &cmd_txs {
                if tx
                    .send(Cmd::Fence {
                        epoch,
                        offset: lines_read,
                    })
                    .is_err()
                {
                    return Ok(lines_read);
                }
            }
        }
    }
    for (p, batch) in batches.iter_mut().enumerate() {
        if !batch.is_empty() {
            let b = std::mem::replace(batch, Vec::with_capacity(BATCH));
            let _ = cmd_txs[p].send(Cmd::Batch(b));
        }
    }
    for tx in &cmd_txs {
        let _ = tx.send(Cmd::Eof);
    }
    Ok(lines_read)
}

#[inline]
fn close_window(
    st: &mut WorkerState,
    w: u64,
    out_rows: &mut Vec<OutRow>,
    pending_removed: &mut Vec<u64>,
) {
    if let Some(win) = st.windows.remove(&w) {
        for map in win.shards {
            for (k, g) in map {
                if g.oc > 0 && g.pc > 0 {
                    out_rows.push(OutRow {
                        w,
                        k,
                        p: st.partition,
                        os: g.os,
                        oc: g.oc,
                        pc: g.pc,
                        oa: g.oa,
                        pa: g.pa,
                    });
                    st.join_rows += 1;
                } else if g.oc > 0 {
                    st.unmatched_orders += 1;
                } else if g.pc > 0 {
                    st.unmatched_payments += 1;
                }
            }
        }
        pending_removed.push(w);
    }
}

fn worker_loop(
    mut st: WorkerState,
    rx: Receiver<Cmd>,
    frame_tx: Sender<Frame>,
    out_tx: Sender<Vec<OutRow>>,
    window_ms: u64,
    lateness: i64,
    start: Instant,
) -> Result<WorkerStats, String> {
    let mut lat_samples: Vec<u32> = Vec::new();
    let mut pauses_us: Vec<u64> = Vec::new();
    let mut out_rows: Vec<OutRow> = Vec::new();
    let mut emitted_mark: usize = 0;
    let mut pending_removed: Vec<u64> = Vec::new();
    let mut dirty_total: usize = 0;
    while let Ok(cmd) = rx.recv() {
        match cmd {
            Cmd::Batch(events) => {
                for ev in events {
                    if ev.q < st.last_seq {
                        st.duplicates += 1;
                        continue;
                    }
                    st.last_seq = ev.q.saturating_add(1);
                    if ev.t < st.wm {
                        st.late_dropped += 1;
                        continue;
                    }
                    if ev.sample {
                        let now = start.elapsed().as_nanos() as u64;
                        let us =
                            (now.saturating_sub(ev.read_ns) / 1000).min(u32::MAX as u64) as u32;
                        lat_samples.push(us);
                    }
                    let cand = ev.t.saturating_sub(lateness);
                    if cand > st.wm {
                        st.wm = cand;
                    }
                    let t = ev.t.max(0) as u64;
                    let w = (t / window_ms + 1) * window_ms;
                    let s = shard_of(ev.k);
                    let win = st.windows.entry(w).or_insert_with(WindowState::new);
                    let g = win.shards[s].entry(ev.k).or_insert(Group {
                        os: u64::MAX,
                        oc: 0,
                        pc: 0,
                        oa: 0,
                        pa: 0,
                    });
                    if ev.side == 0 {
                        g.oc += 1;
                        g.oa = g.oa.wrapping_add(ev.a);
                        if ev.q < g.os {
                            g.os = ev.q;
                        }
                    } else {
                        g.pc += 1;
                        g.pa = g.pa.wrapping_add(ev.a);
                    }
                    win.dirty[s].push(ev.k);
                    dirty_total += 1;
                    let wm = st.wm;
                    if wm >= 0 {
                        let upto = wm as u64;
                        while let Some(first) = st.windows.keys().next().copied() {
                            if first > upto {
                                break;
                            }
                            close_window(&mut st, first, &mut out_rows, &mut pending_removed);
                        }
                    }
                }
            }
            Cmd::Fence { epoch, offset } => {
                let t0 = Instant::now();
                let mut groups: Vec<(u64, u64, Group)> =
                    Vec::with_capacity(dirty_total.min(1 << 20));
                for (w, win) in st.windows.iter_mut() {
                    for s in 0..SHARDS {
                        if win.dirty[s].is_empty() {
                            continue;
                        }
                        let mut keys = std::mem::take(&mut win.dirty[s]);
                        keys.sort_unstable();
                        keys.dedup();
                        let map = &win.shards[s];
                        for k in keys {
                            if let Some(g) = map.get(&k) {
                                groups.push((*w, k, *g));
                            }
                        }
                    }
                }
                dirty_total = 0;
                let emitted = out_rows[emitted_mark..].to_vec();
                emitted_mark = out_rows.len();
                let removed = std::mem::take(&mut pending_removed);
                let frame = Frame {
                    epoch,
                    partition: st.partition,
                    offset,
                    wm: st.wm,
                    last_seq: st.last_seq,
                    duplicates: st.duplicates,
                    late_dropped: st.late_dropped,
                    join_rows: st.join_rows,
                    unmatched_orders: st.unmatched_orders,
                    unmatched_payments: st.unmatched_payments,
                    groups,
                    removed,
                    emitted,
                };
                let pause_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
                pauses_us.push(pause_us);
                if frame_tx.send(frame).is_err() {
                    return Err("checkpoint writer stopped early".to_string());
                }
            }
            Cmd::Eof => break,
        }
    }
    let remaining: Vec<u64> = st.windows.keys().copied().collect();
    for w in remaining {
        close_window(&mut st, w, &mut out_rows, &mut pending_removed);
    }
    if !out_rows.is_empty() {
        let _ = out_tx.send(out_rows);
    }
    Ok(WorkerStats {
        lat_samples,
        pauses_us,
        duplicates: st.duplicates,
        late_dropped: st.late_dropped,
        join_rows: st.join_rows,
        unmatched_orders: st.unmatched_orders,
        unmatched_payments: st.unmatched_payments,
    })
}

fn encode_frame(f: &Frame, buf: &mut Vec<u8>) {
    let _ = writeln!(
        buf,
        "C {} {} {} {} {} {} {} {} {} {} {} {} {}",
        f.epoch,
        f.partition,
        f.offset,
        f.wm,
        f.last_seq,
        f.duplicates,
        f.late_dropped,
        f.join_rows,
        f.unmatched_orders,
        f.unmatched_payments,
        f.groups.len(),
        f.emitted.len(),
        f.removed.len()
    );
    for (w, k, g) in &f.groups {
        let _ = writeln!(
            buf,
            "G {} {} {} {} {} {} {}",
            w, k, g.os, g.oc, g.pc, g.oa, g.pa
        );
    }
    for r in &f.emitted {
        let _ = writeln!(
            buf,
            "E {} {} {} {} {} {} {} {}",
            r.w, r.k, r.p, r.os, r.oc, r.pc, r.oa, r.pa
        );
    }
    for w in &f.removed {
        let _ = writeln!(buf, "X {}", w);
    }
    let _ = writeln!(
        buf,
        "F {} {} {}",
        f.epoch,
        f.partition,
        f.groups.len() + f.emitted.len() + f.removed.len()
    );
}

fn writer_loop(
    rx: Receiver<Frame>,
    dir: Option<String>,
    partitions: usize,
    crash_at: Option<u64>,
) -> Result<u64, String> {
    let dir = match dir {
        Some(d) => d,
        None => {
            while rx.recv().is_ok() {}
            return Ok(0);
        }
    };
    let dirp = Path::new(&dir).to_path_buf();
    let log_path = dirp.join("checkpoint.log");
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| format!("open checkpoint log: {e}"))?;
    let mut ready: BTreeMap<u64, Vec<Frame>> = BTreeMap::new();
    let mut committed: u64 = 0;
    let mut committed_this_run: u64 = 0;
    let mut buf: Vec<u8> = Vec::with_capacity(1 << 20);
    while let Ok(frame) = rx.recv() {
        let epoch = frame.epoch;
        if (frame.partition as usize) >= partitions {
            return Err("frame partition out of range".to_string());
        }
        ready.entry(epoch).or_default().push(frame);
        while let Some(next_epoch) = ready.keys().next().copied() {
            let full = ready
                .get(&next_epoch)
                .map(|v| v.len() == partitions)
                .unwrap_or(false);
            if !full {
                break;
            }
            let mut frames = ready.remove(&next_epoch).unwrap_or_default();
            frames.sort_by_key(|f| f.partition);
            buf.clear();
            for f in &frames {
                encode_frame(f, &mut buf);
            }
            log.write_all(&buf)
                .map_err(|e| format!("write checkpoint log: {e}"))?;
            log.sync_all()
                .map_err(|e| format!("sync checkpoint log: {e}"))?;
            let tmp = dirp.join("manifest.tmp");
            let final_manifest = dirp.join("manifest");
            {
                let mut mf = File::create(&tmp).map_err(|e| format!("create manifest tmp: {e}"))?;
                mf.write_all(format!("epoch {}\n", next_epoch).as_bytes())
                    .map_err(|e| format!("write manifest: {e}"))?;
                mf.sync_all().map_err(|e| format!("sync manifest: {e}"))?;
            }
            fs::rename(&tmp, &final_manifest).map_err(|e| format!("rename manifest: {e}"))?;
            if let Ok(d) = File::open(&dirp) {
                let _ = d.sync_all();
            }
            committed += 1;
            committed_this_run += 1;
            if let Some(n) = crash_at {
                if committed_this_run == n {
                    std::process::abort();
                }
            }
        }
    }
    Ok(committed)
}

fn next_line<'a>(b: &'a [u8], pos: &mut usize) -> Option<&'a str> {
    if *pos >= b.len() {
        return None;
    }
    let nl = b[*pos..].iter().position(|&c| c == b'\n')?;
    let s = std::str::from_utf8(&b[*pos..*pos + nl]).ok()?;
    *pos += nl + 1;
    Some(s)
}

fn recover(dir: &str, partitions: usize) -> Result<Option<Restored>, String> {
    let dirp = Path::new(dir);
    let mpath = dirp.join("manifest");
    if !mpath.exists() {
        return Ok(None);
    }
    let mtext = fs::read_to_string(&mpath).map_err(|e| format!("read manifest: {e}"))?;
    let mut manifest_epoch: u64 = 0;
    for line in mtext.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() == 2 && parts[0] == "epoch" {
            manifest_epoch = parts[1]
                .parse::<u64>()
                .map_err(|_| "bad manifest epoch".to_string())?;
        }
    }
    if manifest_epoch == 0 {
        return Ok(None);
    }
    let log_path = dirp.join("checkpoint.log");
    if !log_path.exists() {
        return Err("manifest exists but checkpoint log is missing".to_string());
    }
    let bytes = fs::read(&log_path).map_err(|e| format!("read checkpoint log: {e}"))?;
    let mut workers: Vec<WorkerState> = (0..partitions)
        .map(|p| WorkerState::new(p as u32))
        .collect();
    let mut rows: Vec<OutRow> = Vec::new();
    let mut offset: u64 = 0;
    let mut pos: usize = 0;
    let mut valid_end: usize = 0;
    let mut epoch_parts: HashMap<u64, u32> = HashMap::new();
    while let Some(header) = next_line(&bytes, &mut pos) {
        let hp: Vec<&str> = header.split_whitespace().collect();
        if hp.len() != 14 || hp[0] != "C" {
            break;
        }
        let epoch: u64 = match hp[1].parse() {
            Ok(v) => v,
            Err(_) => {
                break;
            }
        };
        if epoch > manifest_epoch {
            break;
        }
        let part: usize = match hp[2].parse() {
            Ok(v) => v,
            Err(_) => {
                break;
            }
        };
        let offset_h: u64 = hp[3].parse().unwrap_or(0);
        let wm: i64 = hp[4].parse().unwrap_or(0);
        let last_seq: u64 = hp[5].parse().unwrap_or(0);
        let duplicates: u64 = hp[6].parse().unwrap_or(0);
        let late_dropped: u64 = hp[7].parse().unwrap_or(0);
        let join_rows: u64 = hp[8].parse().unwrap_or(0);
        let unmatched_orders: u64 = hp[9].parse().unwrap_or(0);
        let unmatched_payments: u64 = hp[10].parse().unwrap_or(0);
        let gc: usize = hp[11].parse().unwrap_or(0);
        let ec: usize = hp[12].parse().unwrap_or(0);
        let rc: usize = hp[13].parse().unwrap_or(0);
        if part >= partitions {
            break;
        }
        let mut ok = true;
        let mut groups: Vec<(u64, u64, Group)> = Vec::with_capacity(gc);
        for _ in 0..gc {
            let line = match next_line(&bytes, &mut pos) {
                Some(l) => l,
                None => {
                    ok = false;
                    break;
                }
            };
            let p: Vec<&str> = line.split_whitespace().collect();
            if p.len() != 8 || p[0] != "G" {
                ok = false;
                break;
            }
            let w: u64 = p[1].parse().unwrap_or(0);
            let k: u64 = p[2].parse().unwrap_or(0);
            let os: u64 = p[3].parse().unwrap_or(0);
            let oc: u64 = p[4].parse().unwrap_or(0);
            let pc: u64 = p[5].parse().unwrap_or(0);
            let oa: i64 = p[6].parse().unwrap_or(0);
            let pa: i64 = p[7].parse().unwrap_or(0);
            groups.push((w, k, Group { os, oc, pc, oa, pa }));
        }
        if !ok {
            break;
        }
        let mut emitted: Vec<OutRow> = Vec::with_capacity(ec);
        for _ in 0..ec {
            let line = match next_line(&bytes, &mut pos) {
                Some(l) => l,
                None => {
                    ok = false;
                    break;
                }
            };
            let p: Vec<&str> = line.split_whitespace().collect();
            if p.len() != 9 || p[0] != "E" {
                ok = false;
                break;
            }
            emitted.push(OutRow {
                w: p[1].parse().unwrap_or(0),
                k: p[2].parse().unwrap_or(0),
                p: p[3].parse().unwrap_or(0),
                os: p[4].parse().unwrap_or(0),
                oc: p[5].parse().unwrap_or(0),
                pc: p[6].parse().unwrap_or(0),
                oa: p[7].parse().unwrap_or(0),
                pa: p[8].parse().unwrap_or(0),
            });
        }
        if !ok {
            break;
        }
        let mut removed: Vec<u64> = Vec::with_capacity(rc);
        for _ in 0..rc {
            let line = match next_line(&bytes, &mut pos) {
                Some(l) => l,
                None => {
                    ok = false;
                    break;
                }
            };
            let p: Vec<&str> = line.split_whitespace().collect();
            if p.len() != 2 || p[0] != "X" {
                ok = false;
                break;
            }
            removed.push(p[1].parse().unwrap_or(0));
        }
        if !ok {
            break;
        }
        let footer = match next_line(&bytes, &mut pos) {
            Some(l) => l,
            None => {
                break;
            }
        };
        let fp: Vec<&str> = footer.split_whitespace().collect();
        if fp.len() != 4
            || fp[0] != "F"
            || fp[1].parse::<u64>().unwrap_or(u64::MAX) != epoch
            || fp[2].parse::<u32>().unwrap_or(u32::MAX) != part as u32
            || fp[3].parse::<usize>().unwrap_or(usize::MAX) != gc + ec + rc
        {
            break;
        }
        let st = &mut workers[part];
        st.wm = wm;
        st.last_seq = last_seq;
        st.duplicates = duplicates;
        st.late_dropped = late_dropped;
        st.join_rows = join_rows;
        st.unmatched_orders = unmatched_orders;
        st.unmatched_payments = unmatched_payments;
        for (w, k, g) in groups {
            let win = st.windows.entry(w).or_insert_with(WindowState::new);
            let s = shard_of(k);
            win.shards[s].insert(k, g);
        }
        for r in emitted {
            rows.push(r);
        }
        for w in removed {
            st.windows.remove(&w);
        }
        offset = offset.max(offset_h);
        valid_end = pos;
        *epoch_parts.entry(epoch).or_insert(0) += 1;
    }
    for e in 1..=manifest_epoch {
        if epoch_parts.get(&e).copied().unwrap_or(0) as usize != partitions {
            return Err(format!("checkpoint log has incomplete epoch {e}"));
        }
    }
    if valid_end < bytes.len() {
        let f = OpenOptions::new()
            .write(true)
            .open(&log_path)
            .map_err(|e| format!("open checkpoint log for truncation: {e}"))?;
        f.set_len(valid_end as u64)
            .map_err(|e| format!("truncate checkpoint log: {e}"))?;
        f.sync_all()
            .map_err(|e| format!("sync truncated log: {e}"))?;
    }
    Ok(Some(Restored {
        workers,
        rows,
        offset,
        epoch: manifest_epoch,
    }))
}

fn p99_f64(samples: &[u64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut s = samples.to_vec();
    s.sort_unstable();
    let n = s.len();
    let idx = (((n as f64) * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(n - 1);
    s[idx] as f64 / 1000.0
}

fn peak_rss_kb() -> u64 {
    if let Ok(text) = fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmHWM:") {
                return rest
                    .split_whitespace()
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
            }
        }
    }
    0
}

pub fn run(opts: &RunOpts) -> Result<(), String> {
    let start = Instant::now();
    if opts.partitions == 0 {
        return Err("partitions must be >= 1".to_string());
    }
    if opts.window_ms <= 0 {
        return Err("window-ms must be > 0".to_string());
    }
    if opts.lateness_ms < 0 {
        return Err("lateness-ms must be >= 0".to_string());
    }
    if opts.checkpoint_every > 0 && opts.checkpoint_dir.is_none() {
        return Err("checkpoint-every requires checkpoint-dir".to_string());
    }
    let partitions = opts.partitions as usize;
    let ckpt_every = if opts.checkpoint_dir.is_some() {
        opts.checkpoint_every
    } else {
        0
    };
    let dir = opts.checkpoint_dir.clone();
    let mut workers: Vec<WorkerState> = (0..partitions)
        .map(|p| WorkerState::new(p as u32))
        .collect();
    let mut rows: Vec<OutRow> = Vec::new();
    let mut start_offset: u64 = 0;
    let mut base_epoch: u64 = 0;
    if let Some(d) = &dir {
        fs::create_dir_all(d).map_err(|e| format!("create checkpoint dir: {e}"))?;
        if let Some(rest) = recover(d, partitions)? {
            workers = rest.workers;
            rows = rest.rows;
            start_offset = rest.offset;
            base_epoch = rest.epoch;
        }
    }
    let crash_at: Option<u64> = std::env::var("RILL_CRASH_AT_CHECKPOINT")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0);
    let (frame_tx, frame_rx) = mpsc::channel::<Frame>();
    let writer_dir = dir.clone();
    let writer =
        std::thread::spawn(move || writer_loop(frame_rx, writer_dir, partitions, crash_at));
    let (out_tx, out_rx) = mpsc::channel::<Vec<OutRow>>();
    let mut cmd_txs: Vec<SyncSender<Cmd>> = Vec::with_capacity(partitions);
    let mut handles = Vec::with_capacity(partitions);
    let window_ms = opts.window_ms as u64;
    let lateness = opts.lateness_ms;
    for (p, st) in workers.into_iter().enumerate() {
        let (tx, rx) = mpsc::sync_channel::<Cmd>(QUEUE_BATCHES);
        cmd_txs.push(tx);
        let wtx = frame_tx.clone();
        let otx = out_tx.clone();
        let _ = p;
        handles.push(std::thread::spawn(move || {
            worker_loop(st, rx, wtx, otx, window_ms, lateness, start)
        }));
    }
    drop(out_tx);
    drop(frame_tx);
    let input = opts.input.clone();
    let reader = std::thread::spawn(move || {
        reader_loop(
            input,
            start_offset,
            ckpt_every,
            base_epoch,
            cmd_txs,
            partitions,
            start,
        )
    });
    while let Ok(mut got) = out_rx.recv() {
        rows.append(&mut got);
    }
    let mut lat_samples: Vec<u32> = Vec::new();
    let mut pauses_us: Vec<u64> = Vec::new();
    let mut duplicates: u64 = 0;
    let mut late_dropped: u64 = 0;
    let mut join_rows: u64 = 0;
    let mut unmatched_orders: u64 = 0;
    let mut unmatched_payments: u64 = 0;
    let mut late_by: Vec<u64> = Vec::with_capacity(partitions);
    for h in handles {
        let stats = h
            .join()
            .map_err(|_| "worker thread panicked".to_string())??;
        lat_samples.extend_from_slice(&stats.lat_samples);
        pauses_us.extend_from_slice(&stats.pauses_us);
        duplicates += stats.duplicates;
        late_dropped += stats.late_dropped;
        join_rows += stats.join_rows;
        unmatched_orders += stats.unmatched_orders;
        unmatched_payments += stats.unmatched_payments;
        late_by.push(stats.late_dropped);
    }
    let total_lines = reader
        .join()
        .map_err(|_| "reader thread panicked".to_string())??;
    let committed = writer
        .join()
        .map_err(|_| "writer thread panicked".to_string())??;
    let checkpoints_total = base_epoch + committed;
    rows.sort_unstable_by_key(|r| (r.w, r.k, r.os, r.p));
    let out_file = File::create(&opts.output).map_err(|e| format!("create output: {e}"))?;
    let mut out = BufWriter::with_capacity(1 << 20, out_file);
    for r in &rows {
        writeln!(
            out,
            "{{\"w\":{},\"k\":{},\"p\":{},\"os\":{},\"oc\":{},\"pc\":{},\"oa\":{},\"pa\":{}}}",
            r.w, r.k, r.p, r.os, r.oc, r.pc, r.oa, r.pa
        )
        .map_err(|e| format!("write output: {e}"))?;
    }
    out.flush().map_err(|e| format!("flush output: {e}"))?;
    let elapsed = start.elapsed();
    let elapsed_ms = elapsed.as_millis() as u64;
    let throughput = if elapsed.as_secs_f64() > 0.0 {
        total_lines as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let lat: Vec<u64> = lat_samples.iter().map(|v| *v as u64).collect();
    let late_by_json: Vec<String> = late_by.iter().map(|v| v.to_string()).collect();
    let json = format!(
        "{{\"events_read\":{},\"duplicates\":{},\"late_dropped\":{},\"late_by_partition\":[{}],\"join_rows\":{},\"unmatched_orders\":{},\"unmatched_payments\":{},\"checkpoints\":{},\"elapsed_ms\":{},\"throughput_events_per_sec\":{:.1},\"join_latency_p99_ms\":{:.3},\"checkpoint_pause_p99_ms\":{:.3},\"peak_rss_kb\":{}}}\n",
        total_lines,
        duplicates,
        late_dropped,
        late_by_json.join(","),
        join_rows,
        unmatched_orders,
        unmatched_payments,
        checkpoints_total,
        elapsed_ms,
        throughput,
        p99_f64(&lat),
        p99_f64(&pauses_us),
        peak_rss_kb()
    );
    fs::write(&opts.metrics, json).map_err(|e| format!("write metrics: {e}"))?;
    Ok(())
}
