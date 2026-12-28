//! Baseline Rill engine: a straightforward single-worker implementation.
//!
//! The baseline is intentionally simple: one global mutex protects all join
//! state and emitted rows, every input line is parsed with generic string
//! splitting, and each checkpoint clones the entire state and writes it
//! synchronously while the worker is blocked.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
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

#[derive(Clone, Copy)]
struct Event {
    side: u8,
    p: u32,
    q: u64,
    t: i64,
    k: u64,
    a: i64,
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

#[derive(Clone)]
struct State {
    windows: BTreeMap<(u32, u64), HashMap<u64, Group>>,
    emitted: Vec<OutRow>,
    wm: Vec<i64>,
    last_seq: Vec<u64>,
    late_by: Vec<u64>,
    duplicates: u64,
    late_dropped: u64,
    join_rows: u64,
    unmatched_orders: u64,
    unmatched_payments: u64,
    events_read: u64,
    checkpoints: u64,
}

impl State {
    fn new(partitions: usize) -> State {
        State {
            windows: BTreeMap::new(),
            emitted: Vec::new(),
            wm: vec![i64::MIN / 4; partitions],
            last_seq: vec![0; partitions],
            late_by: vec![0; partitions],
            duplicates: 0,
            late_dropped: 0,
            join_rows: 0,
            unmatched_orders: 0,
            unmatched_payments: 0,
            events_read: 0,
            checkpoints: 0,
        }
    }
}

enum Msg {
    Ev(Event, Instant),
    Checkpoint { offset: u64 },
    Eof,
}

struct WorkerOut {
    state: State,
    lat_samples: Vec<u32>,
    pauses_us: Vec<u64>,
}

/// Naive JSON field extraction: locate the quoted key, copy the raw value into
/// an owned String and parse it afterwards. This per-field scan plus allocation
/// is intentional: the baseline is meant to be slow and easy to understand.
fn extract_field(line: &str, key: &str) -> Result<String, String> {
    let needle = format!("\"{key}\":");
    let start = line
        .find(&needle)
        .ok_or_else(|| format!("missing field {key}"))?
        + needle.len();
    let rest = &line[start..];
    if let Some(after_quote) = rest.strip_prefix('"') {
        let end = after_quote
            .find('"')
            .ok_or_else(|| format!("unterminated string in {key}"))?;
        Ok(after_quote[..end].to_string())
    } else {
        let end = rest
            .find([',', '}'])
            .ok_or_else(|| format!("unterminated number in {key}"))?;
        Ok(rest[..end].to_string())
    }
}

fn parse_event(line: &str, sample: bool) -> Result<Event, String> {
    if !line.starts_with('{') || !line.ends_with('}') {
        return Err("event line must be a JSON object".to_string());
    }
    let side = match extract_field(line, "s")?.as_str() {
        "o" => 0u8,
        "p" => 1u8,
        other => return Err(format!("bad side {other}")),
    };
    let p = extract_field(line, "p")?
        .parse::<u32>()
        .map_err(|_| "bad p".to_string())?;
    let q = extract_field(line, "q")?
        .parse::<u64>()
        .map_err(|_| "bad q".to_string())?;
    let t = extract_field(line, "t")?
        .parse::<i64>()
        .map_err(|_| "bad t".to_string())?;
    let k = extract_field(line, "k")?
        .parse::<u64>()
        .map_err(|_| "bad k".to_string())?;
    let a = extract_field(line, "a")?
        .parse::<i64>()
        .map_err(|_| "bad a".to_string())?;
    Ok(Event {
        side,
        p,
        q,
        t,
        k,
        a,
        sample,
    })
}

fn close_partition_windows(st: &mut State, p: u32, up_to: u64) {
    let keys: Vec<(u32, u64)> = st
        .windows
        .range((p, 0)..=(p, up_to))
        .map(|(key, _)| *key)
        .collect();
    for key in keys {
        if let Some(map) = st.windows.remove(&key) {
            let w = key.1;
            for (k, g) in map {
                if g.oc > 0 && g.pc > 0 {
                    st.emitted.push(OutRow {
                        w,
                        k,
                        p,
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
    }
}

fn encode_state(s: &State) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(1 << 20);
    let _ = writeln!(out, "RILL-BASELINE-STATE-1");
    let _ = writeln!(out, "checkpoints {}", s.checkpoints);
    let _ = writeln!(out, "events_read {}", s.events_read);
    let _ = writeln!(
        out,
        "counters {} {} {} {} {}",
        s.duplicates, s.late_dropped, s.join_rows, s.unmatched_orders, s.unmatched_payments
    );
    let _ = write!(out, "late");
    for v in &s.late_by {
        let _ = write!(out, " {v}");
    }
    let _ = writeln!(out);
    let _ = write!(out, "wm");
    for v in &s.wm {
        let _ = write!(out, " {v}");
    }
    let _ = writeln!(out);
    let _ = write!(out, "lastseq");
    for v in &s.last_seq {
        let _ = write!(out, " {v}");
    }
    let _ = writeln!(out);
    for ((p, w), map) in &s.windows {
        for (k, g) in map {
            let _ = writeln!(
                out,
                "G {} {} {} {} {} {} {} {}",
                p, w, k, g.os, g.oc, g.pc, g.oa, g.pa
            );
        }
    }
    for r in &s.emitted {
        let _ = writeln!(
            out,
            "E {} {} {} {} {} {} {} {}",
            r.w, r.k, r.p, r.os, r.oc, r.pc, r.oa, r.pa
        );
    }
    let _ = writeln!(out, "END");
    out
}

fn parse_num<T: std::str::FromStr>(parts: &[&str], i: usize) -> Result<T, String> {
    parts
        .get(i)
        .ok_or_else(|| "truncated checkpoint line".to_string())?
        .parse::<T>()
        .map_err(|_| "bad number in checkpoint".to_string())
}

fn vector_of<T: std::str::FromStr>(
    parts: &[&str],
    from: usize,
    len: usize,
) -> Result<Vec<T>, String> {
    if parts.len() != from + len {
        return Err("checkpoint vector length mismatch".to_string());
    }
    let mut out = Vec::with_capacity(len);
    for i in from..from + len {
        out.push(parse_num::<T>(parts, i)?);
    }
    Ok(out)
}

fn decode_state(bytes: &[u8], partitions: usize) -> Result<State, String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "checkpoint is not utf8".to_string())?;
    let mut lines = text.lines();
    if lines.next() != Some("RILL-BASELINE-STATE-1") {
        return Err("bad checkpoint header".to_string());
    }
    let mut st = State::new(partitions);
    let mut ended = false;
    for line in lines {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        match parts[0] {
            "checkpoints" => st.checkpoints = parse_num(&parts, 1)?,
            "events_read" => st.events_read = parse_num(&parts, 1)?,
            "counters" => {
                st.duplicates = parse_num(&parts, 1)?;
                st.late_dropped = parse_num(&parts, 2)?;
                st.join_rows = parse_num(&parts, 3)?;
                st.unmatched_orders = parse_num(&parts, 4)?;
                st.unmatched_payments = parse_num(&parts, 5)?;
            }
            "late" => st.late_by = vector_of(&parts, 1, partitions)?,
            "wm" => st.wm = vector_of(&parts, 1, partitions)?,
            "lastseq" => st.last_seq = vector_of(&parts, 1, partitions)?,
            "G" => {
                let p: u32 = parse_num(&parts, 1)?;
                let w: u64 = parse_num(&parts, 2)?;
                let k: u64 = parse_num(&parts, 3)?;
                let os: u64 = parse_num(&parts, 4)?;
                let oc: u64 = parse_num(&parts, 5)?;
                let pc: u64 = parse_num(&parts, 6)?;
                let oa: i64 = parse_num(&parts, 7)?;
                let pa: i64 = parse_num(&parts, 8)?;
                if p as usize >= partitions {
                    return Err("group partition out of range".to_string());
                }
                st.windows
                    .entry((p, w))
                    .or_default()
                    .insert(k, Group { os, oc, pc, oa, pa });
            }
            "E" => {
                let w: u64 = parse_num(&parts, 1)?;
                let k: u64 = parse_num(&parts, 2)?;
                let p: u32 = parse_num(&parts, 3)?;
                let os: u64 = parse_num(&parts, 4)?;
                let oc: u64 = parse_num(&parts, 5)?;
                let pc: u64 = parse_num(&parts, 6)?;
                let oa: i64 = parse_num(&parts, 7)?;
                let pa: i64 = parse_num(&parts, 8)?;
                st.emitted.push(OutRow {
                    w,
                    k,
                    p,
                    os,
                    oc,
                    pc,
                    oa,
                    pa,
                });
            }
            "END" => {
                ended = true;
                break;
            }
            other => return Err(format!("unknown checkpoint record {other}")),
        }
    }
    if !ended {
        return Err("checkpoint is truncated".to_string());
    }
    Ok(st)
}

fn write_checkpoint(dir: &str, bytes: &[u8]) -> Result<(), String> {
    let dir_path = std::path::Path::new(dir);
    fs::create_dir_all(dir_path).map_err(|e| format!("create checkpoint dir: {e}"))?;
    let tmp = dir_path.join("state.tmp");
    let final_path = dir_path.join("state.txt");
    {
        let mut f = File::create(&tmp).map_err(|e| format!("create checkpoint tmp: {e}"))?;
        f.write_all(bytes)
            .map_err(|e| format!("write checkpoint: {e}"))?;
        f.sync_all().map_err(|e| format!("sync checkpoint: {e}"))?;
    }
    fs::rename(&tmp, &final_path).map_err(|e| format!("rename checkpoint: {e}"))?;
    if let Ok(d) = File::open(dir_path) {
        let _ = d.sync_all();
    }
    Ok(())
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
    let ckpt_dir = opts.checkpoint_dir.clone();

    let mut state = State::new(partitions);
    if let Some(dir) = &ckpt_dir {
        let path = std::path::Path::new(dir).join("state.txt");
        if path.exists() {
            let bytes = fs::read(&path).map_err(|e| format!("read checkpoint: {e}"))?;
            state = decode_state(&bytes, partitions)?;
        } else {
            fs::create_dir_all(dir).map_err(|e| format!("create checkpoint dir: {e}"))?;
        }
    }
    let start_offset = state.events_read;
    let state = Arc::new(Mutex::new(state));
    let (tx, rx) = mpsc::channel::<Msg>();
    let input = opts.input.clone();
    let reader = std::thread::spawn(move || -> Result<(), String> {
        let file = File::open(&input).map_err(|e| format!("open input: {e}"))?;
        let mut reader = BufReader::with_capacity(1 << 20, file);
        let mut line = String::new();
        let mut lines_read: u64 = 0;
        let mut index: u64 = 0;
        loop {
            line.clear();
            let n = reader
                .read_line(&mut line)
                .map_err(|e| format!("read input: {e}"))?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                continue;
            }
            if lines_read < start_offset {
                lines_read += 1;
                index += 1;
                continue;
            }
            let at = Instant::now();
            let ev = parse_event(trimmed, index % 16 == 0)?;
            index += 1;
            if tx.send(Msg::Ev(ev, at)).is_err() {
                break;
            }
            lines_read += 1;
            if ckpt_every > 0 && lines_read % ckpt_every == 0 {
                // The baseline never exerts backpressure: the reader hands the
                // checkpoint request to the queue and keeps parsing ahead.
                if tx.send(Msg::Checkpoint { offset: lines_read }).is_err() {
                    break;
                }
            }
        }
        let _ = tx.send(Msg::Eof);
        Ok(())
    });

    let crash_at: Option<u64> = std::env::var("RILL_CRASH_AT_CHECKPOINT")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0);
    let window_ms = opts.window_ms as u64;
    let lateness = opts.lateness_ms;
    let state_for_worker = Arc::clone(&state);
    let ckpt_dir_for_worker = ckpt_dir.clone();
    let worker = std::thread::spawn(move || -> Result<WorkerOut, String> {
        let state = state_for_worker;
        let mut lat_samples: Vec<u32> = Vec::new();
        let mut pauses_us: Vec<u64> = Vec::new();
        let mut committed_this_run: u64 = 0;
        while let Ok(msg) = rx.recv() {
            match msg {
                Msg::Ev(ev, at) => {
                    let mut st = state
                        .lock()
                        .map_err(|_| "state lock poisoned".to_string())?;
                    st.events_read += 1;
                    let p = ev.p as usize;
                    if p >= partitions {
                        return Err(format!("partition {} out of range", ev.p));
                    }
                    // last_seq stores (last accepted seq + 1); zero means none seen.
                    if ev.q < st.last_seq[p] {
                        st.duplicates += 1;
                        continue;
                    }
                    st.last_seq[p] = ev.q.saturating_add(1);
                    if ev.t < st.wm[p] {
                        st.late_dropped += 1;
                        st.late_by[p] += 1;
                        continue;
                    }
                    let candidate_wm = ev.t.saturating_sub(lateness);
                    if candidate_wm > st.wm[p] {
                        st.wm[p] = candidate_wm;
                    }
                    let t = ev.t.max(0) as u64;
                    let w = (t / window_ms + 1) * window_ms;
                    let group = st
                        .windows
                        .entry((ev.p, w))
                        .or_default()
                        .entry(ev.k)
                        .or_insert(Group {
                            os: u64::MAX,
                            oc: 0,
                            pc: 0,
                            oa: 0,
                            pa: 0,
                        });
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
                    let wm = st.wm[p];
                    if wm >= 0 {
                        close_partition_windows(&mut st, ev.p, wm as u64);
                    }
                    drop(st);
                    if ev.sample {
                        let us = at.elapsed().as_micros().min(u32::MAX as u128) as u32;
                        lat_samples.push(us);
                    }
                }
                Msg::Checkpoint { offset } => {
                    let t0 = Instant::now();
                    let bytes = {
                        let mut st = state
                            .lock()
                            .map_err(|_| "state lock poisoned".to_string())?;
                        st.events_read = offset;
                        st.checkpoints += 1;
                        let snapshot = st.clone();
                        encode_state(&snapshot)
                    };
                    let dir = ckpt_dir_for_worker
                        .as_deref()
                        .ok_or_else(|| "checkpoint dir missing".to_string())?;
                    write_checkpoint(dir, &bytes)?;
                    committed_this_run += 1;
                    pauses_us.push(t0.elapsed().as_micros().min(u64::MAX as u128) as u64);
                    if let Some(n) = crash_at {
                        if committed_this_run == n {
                            std::process::abort();
                        }
                    }
                }
                Msg::Eof => break,
            }
        }
        let mut st = state
            .lock()
            .map_err(|_| "state lock poisoned".to_string())?;
        while let Some(((p, w), map)) = st.windows.pop_first() {
            for (k, g) in map {
                if g.oc > 0 && g.pc > 0 {
                    st.emitted.push(OutRow {
                        w,
                        k,
                        p,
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
        drop(st);
        let st = match Arc::try_unwrap(state) {
            Ok(m) => m
                .into_inner()
                .map_err(|_| "state lock poisoned".to_string())?,
            Err(_) => return Err("state still shared at shutdown".to_string()),
        };
        Ok(WorkerOut {
            state: st,
            lat_samples,
            pauses_us,
        })
    });
    drop(state);

    let reader_res = reader
        .join()
        .map_err(|_| "reader thread panicked".to_string())?;
    let worker_res = worker
        .join()
        .map_err(|_| "worker thread panicked".to_string())?;
    reader_res?;
    let worker_out = worker_res?;
    let worker_state = worker_out.state;
    let late_by_counts = worker_state.late_by;
    let events_read = worker_state.events_read;
    let duplicates = worker_state.duplicates;
    let late_dropped = worker_state.late_dropped;
    let join_rows = worker_state.join_rows;
    let unmatched_orders = worker_state.unmatched_orders;
    let unmatched_payments = worker_state.unmatched_payments;
    let checkpoints = worker_state.checkpoints;
    let mut rows = worker_state.emitted;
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
    let lat: Vec<u64> = worker_out.lat_samples.iter().map(|v| *v as u64).collect();
    let throughput = if elapsed.as_secs_f64() > 0.0 {
        events_read as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let late_by: Vec<String> = late_by_counts.iter().map(|v| v.to_string()).collect();
    let json = format!(
        "{{\"events_read\":{},\"duplicates\":{},\"late_dropped\":{},\"late_by_partition\":[{}],\"join_rows\":{},\"unmatched_orders\":{},\"unmatched_payments\":{},\"checkpoints\":{},\"elapsed_ms\":{},\"throughput_events_per_sec\":{:.1},\"join_latency_p99_ms\":{:.3},\"checkpoint_pause_p99_ms\":{:.3},\"peak_rss_kb\":{}}}\n",
        events_read,
        duplicates,
        late_dropped,
        late_by.join(","),
        join_rows,
        unmatched_orders,
        unmatched_payments,
        checkpoints,
        elapsed_ms,
        throughput,
        p99_f64(&lat),
        p99_f64(&worker_out.pauses_us),
        peak_rss_kb()
    );
    fs::write(&opts.metrics, json).map_err(|e| format!("write metrics: {e}"))?;
    Ok(())
}
