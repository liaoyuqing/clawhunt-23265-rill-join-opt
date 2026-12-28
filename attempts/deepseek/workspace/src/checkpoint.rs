//! Durable checkpoints as a single append-only journal.
//!
//! `journal.bin` is a sequence of self-describing records:
//!
//! ```text
//! magic "RILLJRN1" | body_len u64 | checksum u64 | body
//! body = state_len u32 | state snapshot | new_rows u64 | new_rows * 60 bytes
//! ```
//!
//! `state` is the complete engine state (active windows, watermarks, sequence
//! numbers, counters) at the checkpoint offset and `new rows` are the matched
//! output rows emitted since the previous committed checkpoint. A checkpoint
//! commits by appending one record and fsyncing the journal; there is no
//! rename, so the common path costs one fsync. On recovery the journal is
//! replayed record by record; the first record with a bad magic, a truncated
//! body or a checksum mismatch ends the replay, so a crash while appending can
//! never corrupt or hide the last committed checkpoint. The journal is then
//! truncated to the end of the last valid record before new records are
//! appended.
//!
//! Serialisation, the append and the fsync run on a dedicated writer thread.
//! The processing thread only freezes the current output-row chunk, clones the
//! small active window state and queues the snapshot, so the reported
//! checkpoint pause is just that hand-off time.

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;

use crate::state::{Emitted, EngineState, Group, GroupMap, OutRow};

const JOURNAL_MAGIC: &[u8; 8] = b"RILLJRN1";
const JOURNAL_FILE: &str = "journal.bin";
const RECORD_HEADER: usize = 24;
/// Serialised size of one output row: 8+8+4+8+8+8+8+8 bytes.
pub const ROW_BYTES: usize = 60;

/// Snapshot replayed from the journal.
pub struct Loaded {
    pub state: EngineState,
    pub emitted: Emitted,
    pub rows_count: u64,
    pub valid_end: u64,
}

/// One checkpoint request handed to the writer thread.
pub struct CheckpointJob {
    pub state: EngineState,
    pub chunks: Vec<Arc<Vec<OutRow>>>,
    pub rows_total: u64,
}

fn push_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn push_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn push_i64(buf: &mut Vec<u8>, value: i64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

fn encode_row(row: &OutRow, out: &mut Vec<u8>) {
    push_u64(out, row.w);
    push_u64(out, row.k);
    push_u32(out, row.p);
    push_u64(out, row.os);
    push_u64(out, row.oc);
    push_u64(out, row.pc);
    push_i64(out, row.oa);
    push_i64(out, row.pa);
}

fn le_u32(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
}

fn le_u64(bytes: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        bytes[off],
        bytes[off + 1],
        bytes[off + 2],
        bytes[off + 3],
        bytes[off + 4],
        bytes[off + 5],
        bytes[off + 6],
        bytes[off + 7],
    ])
}

fn le_i64(bytes: &[u8], off: usize) -> i64 {
    i64::from_le_bytes([
        bytes[off],
        bytes[off + 1],
        bytes[off + 2],
        bytes[off + 3],
        bytes[off + 4],
        bytes[off + 5],
        bytes[off + 6],
        bytes[off + 7],
    ])
}

fn decode_row(bytes: &[u8]) -> OutRow {
    OutRow {
        w: le_u64(bytes, 0),
        k: le_u64(bytes, 8),
        p: le_u32(bytes, 16),
        os: le_u64(bytes, 20),
        oc: le_u64(bytes, 28),
        pc: le_u64(bytes, 36),
        oa: le_i64(bytes, 44),
        pa: le_i64(bytes, 52),
    }
}

/// 64-bit checksum used to reject torn or corrupt journal records.
fn checksum(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ (bytes.len() as u64);
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let value = le_u64(chunk, 0);
        hash ^= value;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        hash ^= hash >> 32;
    }
    for byte in chunks.remainder() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Serialise the engine state (everything except emitted rows).
pub fn encode_state(state: &EngineState, buf: &mut Vec<u8>) {
    buf.clear();
    push_u64(buf, state.ctr.events_read);
    push_u64(buf, state.ctr.duplicates);
    push_u64(buf, state.ctr.late_dropped);
    push_u64(buf, state.ctr.join_rows);
    push_u64(buf, state.ctr.unmatched_orders);
    push_u64(buf, state.ctr.unmatched_payments);
    push_u64(buf, state.ctr.checkpoints);
    push_u32(buf, state.partitions as u32);
    for value in &state.late_by {
        push_u64(buf, *value);
    }
    for value in &state.wm {
        push_i64(buf, *value);
    }
    for value in &state.last_seq {
        push_u64(buf, *value);
    }
    let mut buckets: u32 = 0;
    for windows in &state.active {
        buckets = buckets.wrapping_add(windows.len() as u32);
    }
    push_u32(buf, buckets);
    for (p, windows) in state.active.iter().enumerate() {
        for (w, map) in windows {
            push_u32(buf, p as u32);
            push_u64(buf, *w);
            push_u64(buf, map.len() as u64);
            for (key, group) in map.entries() {
                push_u64(buf, *key);
                push_u64(buf, group.os);
                push_u64(buf, group.oc);
                push_u64(buf, group.pc);
                push_i64(buf, group.oa);
                push_i64(buf, group.pa);
            }
        }
    }
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Cursor<'a> {
        Cursor { data, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| "checkpoint is truncated".to_string())?;
        if end > self.data.len() {
            return Err("checkpoint is truncated".to_string());
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u32(&mut self) -> Result<u32, String> {
        let bytes = self.take(4)?;
        Ok(le_u32(bytes, 0))
    }

    fn u64(&mut self) -> Result<u64, String> {
        let bytes = self.take(8)?;
        Ok(le_u64(bytes, 0))
    }

    fn i64(&mut self) -> Result<i64, String> {
        let bytes = self.take(8)?;
        Ok(le_i64(bytes, 0))
    }
}

fn decode_state(
    data: &[u8],
    partitions: usize,
    window_ms: u64,
    lateness: i64,
) -> Result<EngineState, String> {
    let mut cursor = Cursor::new(data);
    let mut state = EngineState::new(partitions, window_ms, lateness);
    state.ctr.events_read = cursor.u64()?;
    state.ctr.duplicates = cursor.u64()?;
    state.ctr.late_dropped = cursor.u64()?;
    state.ctr.join_rows = cursor.u64()?;
    state.ctr.unmatched_orders = cursor.u64()?;
    state.ctr.unmatched_payments = cursor.u64()?;
    state.ctr.checkpoints = cursor.u64()?;
    let stored_partitions = cursor.u32()? as usize;
    if stored_partitions != partitions {
        return Err("checkpoint partition count mismatch".to_string());
    }
    for slot in &mut state.late_by {
        *slot = cursor.u64()?;
    }
    for slot in &mut state.wm {
        *slot = cursor.i64()?;
    }
    for slot in &mut state.last_seq {
        *slot = cursor.u64()?;
    }
    let buckets = cursor.u32()? as usize;
    if buckets > data.len() / 20 + 1 {
        return Err("checkpoint bucket count invalid".to_string());
    }
    let mut previous: Vec<Option<u64>> = vec![None; partitions];
    for _ in 0..buckets {
        let p = cursor.u32()? as usize;
        if p >= partitions {
            return Err("checkpoint partition out of range".to_string());
        }
        let w = cursor.u64()?;
        if let Some(prev) = previous[p] {
            if w <= prev {
                return Err("checkpoint windows out of order".to_string());
            }
        }
        previous[p] = Some(w);
        let group_count = cursor.u64()?;
        let remaining = data.len().saturating_sub(cursor.pos);
        if group_count > (remaining / 48 + 1) as u64 {
            return Err("checkpoint group count invalid".to_string());
        }
        let mut entries: Vec<(u64, Group)> = Vec::with_capacity(group_count as usize);
        for _ in 0..group_count {
            let key = cursor.u64()?;
            let group = Group {
                os: cursor.u64()?,
                oc: cursor.u64()?,
                pc: cursor.u64()?,
                oa: cursor.i64()?,
                pa: cursor.i64()?,
            };
            entries.push((key, group));
        }
        state.active[p].push((w, GroupMap::from_entries(entries)));
    }
    if cursor.pos != data.len() {
        return Err("checkpoint has trailing bytes".to_string());
    }
    Ok(state)
}

/// Decode one journal record body and append its new rows to `emitted`.
fn decode_record_body(
    body: &[u8],
    partitions: usize,
    window_ms: u64,
    lateness: i64,
    emitted: &mut Emitted,
) -> Result<(EngineState, u64), String> {
    let mut cursor = Cursor::new(body);
    let state_len = cursor.u32()? as usize;
    let state_bytes = cursor.take(state_len)?;
    let state = decode_state(state_bytes, partitions, window_ms, lateness)?;
    let new_rows = cursor.u64()?;
    let remaining = body.len() - cursor.pos;
    if new_rows > (remaining / ROW_BYTES) as u64 || new_rows * ROW_BYTES as u64 != remaining as u64
    {
        return Err("checkpoint row block invalid".to_string());
    }
    for _ in 0..new_rows {
        let row_bytes = cursor.take(ROW_BYTES)?;
        emitted.push(decode_row(row_bytes));
    }
    if cursor.pos != body.len() {
        return Err("checkpoint record has trailing bytes".to_string());
    }
    Ok((state, new_rows))
}

/// Replay the journal and return the last committed snapshot, if any.
pub fn load(
    dir: &str,
    partitions: usize,
    window_ms: u64,
    lateness: i64,
) -> Result<Option<Loaded>, String> {
    let path = Path::new(dir).join(JOURNAL_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let file = File::open(&path).map_err(|e| format!("read checkpoint: {e}"))?;
    let file_len = file
        .metadata()
        .map_err(|e| format!("read checkpoint metadata: {e}"))?
        .len();
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut header = [0u8; RECORD_HEADER];
    let mut body: Vec<u8> = Vec::new();
    let mut offset: u64 = 0;
    let mut valid_end: u64 = 0;
    let mut valid_rows: u64 = 0;
    let mut last_state: Option<EngineState> = None;
    let mut emitted = Emitted::new();
    loop {
        if file_len < offset + RECORD_HEADER as u64 {
            break;
        }
        if reader.read_exact(&mut header).is_err() {
            break;
        }
        if &header[..8] != JOURNAL_MAGIC {
            break;
        }
        let body_len = le_u64(&header, 8);
        let expected_sum = le_u64(&header, 16);
        if body_len > (1u64 << 32) || file_len < offset + RECORD_HEADER as u64 + body_len {
            break;
        }
        body.resize(body_len as usize, 0);
        if reader.read_exact(&mut body).is_err() {
            break;
        }
        if checksum(&body) != expected_sum {
            break;
        }
        match decode_record_body(&body, partitions, window_ms, lateness, &mut emitted) {
            Ok((state, new_rows)) => {
                last_state = Some(state);
                valid_rows += new_rows;
                offset += RECORD_HEADER as u64 + body_len;
                valid_end = offset;
            }
            Err(_) => break,
        }
    }
    match last_state {
        Some(state) => Ok(Some(Loaded {
            state,
            emitted,
            rows_count: valid_rows,
            valid_end,
        })),
        None => Ok(None),
    }
}

/// Sender half of the checkpoint queue plus the writer thread handle.
pub struct Writer {
    tx: Sender<CheckpointJob>,
    handle: JoinHandle<Result<(), String>>,
}

impl Writer {
    /// Queue a snapshot. The channel is unbounded so the processing path never
    /// blocks on a slow disk; snapshot memory is bounded by the number of
    /// checkpoints requested for the run.
    pub fn send(&self, job: CheckpointJob) -> Result<(), String> {
        self.tx
            .send(job)
            .map_err(|_| "checkpoint writer stopped".to_string())
    }

    /// Close the queue, wait until every queued checkpoint is durable and
    /// propagate any writer error.
    pub fn finish(self) -> Result<(), String> {
        let Writer { tx, handle } = self;
        drop(tx);
        match handle.join() {
            Ok(result) => result,
            Err(_) => Err("checkpoint writer thread panicked".to_string()),
        }
    }
}

struct WriterState {
    journal: File,
    persisted_rows: u64,
    state_buf: Vec<u8>,
    body_buf: Vec<u8>,
}

impl WriterState {
    fn commit(&mut self, job: &CheckpointJob) -> Result<(), String> {
        if job.rows_total < self.persisted_rows {
            return Err("checkpoint row count regressed".to_string());
        }
        let new_rows = job.rows_total - self.persisted_rows;
        encode_state(&job.state, &mut self.state_buf);
        let state_len = u32::try_from(self.state_buf.len())
            .map_err(|_| "checkpoint state too large".to_string())?;
        self.body_buf.clear();
        self.body_buf.extend_from_slice(&state_len.to_le_bytes());
        self.body_buf.extend_from_slice(&self.state_buf);
        self.body_buf.extend_from_slice(&new_rows.to_le_bytes());
        if new_rows > 0 {
            self.body_buf.reserve(new_rows as usize * ROW_BYTES);
            let mut chunk_start: u64 = 0;
            let mut covered = false;
            for chunk in &job.chunks {
                let chunk_len = chunk.len() as u64;
                let chunk_end = chunk_start + chunk_len;
                if chunk_end > self.persisted_rows && chunk_start < job.rows_total {
                    let lo = self.persisted_rows.saturating_sub(chunk_start) as usize;
                    let hi = (job.rows_total.min(chunk_end) - chunk_start) as usize;
                    for row in &chunk[lo..hi] {
                        encode_row(row, &mut self.body_buf);
                    }
                }
                chunk_start = chunk_end;
                if chunk_start >= job.rows_total {
                    covered = true;
                    break;
                }
            }
            if !covered {
                return Err("checkpoint rows missing".to_string());
            }
        }
        let mut header = [0u8; RECORD_HEADER];
        header[..8].copy_from_slice(JOURNAL_MAGIC);
        header[8..16].copy_from_slice(&(self.body_buf.len() as u64).to_le_bytes());
        header[16..24].copy_from_slice(&checksum(&self.body_buf).to_le_bytes());
        self.journal
            .write_all(&header)
            .map_err(|e| format!("write checkpoint header: {e}"))?;
        self.journal
            .write_all(&self.body_buf)
            .map_err(|e| format!("write checkpoint body: {e}"))?;
        self.journal
            .sync_all()
            .map_err(|e| format!("sync checkpoint: {e}"))?;
        self.persisted_rows = job.rows_total;
        Ok(())
    }
}

fn writer_loop(
    rx: Receiver<CheckpointJob>,
    journal: File,
    persisted_rows: u64,
    crash_at: Option<u64>,
) -> Result<(), String> {
    let mut state = WriterState {
        journal,
        persisted_rows,
        state_buf: Vec::with_capacity(1 << 20),
        body_buf: Vec::with_capacity(2 << 20),
    };
    let mut first_error: Option<String> = None;
    let mut committed_this_run: u64 = 0;
    while let Ok(job) = rx.recv() {
        if first_error.is_some() {
            continue;
        }
        match state.commit(&job) {
            Ok(()) => {
                committed_this_run += 1;
                if let Some(limit) = crash_at {
                    if committed_this_run == limit {
                        std::process::abort();
                    }
                }
            }
            Err(error) => first_error = Some(error),
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Truncate the journal to its last valid record and start the writer thread.
pub fn start_writer(
    dir: &str,
    committed_rows: u64,
    valid_end: u64,
    crash_at: Option<u64>,
) -> Result<Writer, String> {
    let dir_path = PathBuf::from(dir);
    fs::create_dir_all(&dir_path).map_err(|e| format!("create checkpoint dir: {e}"))?;
    let journal_path = dir_path.join(JOURNAL_FILE);
    {
        let journal = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&journal_path)
            .map_err(|e| format!("open checkpoint journal: {e}"))?;
        journal
            .set_len(valid_end)
            .map_err(|e| format!("truncate checkpoint journal: {e}"))?;
        journal
            .sync_all()
            .map_err(|e| format!("sync checkpoint journal: {e}"))?;
    }
    if let Ok(handle) = File::open(&dir_path) {
        let _ = handle.sync_all();
    }
    let journal = OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .map_err(|e| format!("open checkpoint journal: {e}"))?;
    let (tx, rx) = mpsc::channel::<CheckpointJob>();
    let handle = std::thread::Builder::new()
        .name("rill-checkpoint".to_string())
        .spawn(move || writer_loop(rx, journal, committed_rows, crash_at))
        .map_err(|e| format!("spawn checkpoint writer: {e}"))?;
    Ok(Writer { tx, handle })
}
