//! Optimised Rill engine: one processing thread plus an asynchronous,
//! incremental checkpoint writer.
//!
//! The processing thread reads, parses and applies events without locks or
//! channels. Checkpointing freezes the current output-row chunk, clones the
//! small active window state, and queues the snapshot for the writer thread,
//! which serialises it, appends only the new output rows and fsyncs. This
//! keeps the processing path pause independent of state size and disk latency
//! while remaining crash-safe: rows are fsynced before the atomically renamed
//! state snapshot that references them.

use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::time::Instant;

use crate::checkpoint::{self, CheckpointJob, Writer};
use crate::event;
use crate::output;
use crate::state::{Emitted, EngineState};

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

fn p99_f64(samples: &[u64]) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    let idx = (((n as f64) * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(n - 1);
    sorted[idx] as f64 / 1000.0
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

fn crash_limit() -> Option<u64> {
    std::env::var("RILL_CRASH_AT_CHECKPOINT")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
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
    let checkpoint_dir = opts.checkpoint_dir.clone();
    let checkpoint_every = if checkpoint_dir.is_some() {
        opts.checkpoint_every
    } else {
        0
    };
    let window_ms = opts.window_ms as u64;
    let lateness = opts.lateness_ms;

    let loaded = match &checkpoint_dir {
        Some(dir) => {
            fs::create_dir_all(dir).map_err(|e| format!("create checkpoint dir: {e}"))?;
            checkpoint::load(dir, partitions, window_ms, lateness)?
        }
        None => None,
    };
    let (mut state, mut emitted, committed_rows, journal_end) = match loaded {
        Some(loaded) => (
            loaded.state,
            loaded.emitted,
            loaded.rows_count,
            loaded.valid_end,
        ),
        None => (
            EngineState::new(partitions, window_ms, lateness),
            Emitted::new(),
            0,
            0,
        ),
    };
    let start_offset = state.ctr.events_read;
    let crash_at = crash_limit();
    let writer: Option<Writer> = if checkpoint_every > 0 {
        let dir = checkpoint_dir
            .as_deref()
            .ok_or_else(|| "checkpoint dir missing".to_string())?;
        Some(checkpoint::start_writer(
            dir,
            committed_rows,
            journal_end,
            crash_at,
        )?)
    } else {
        None
    };

    let mut lat_samples: Vec<u32> = Vec::new();
    let mut pauses_us: Vec<u64> = Vec::new();
    let mut run_result: Result<(), String> = Ok(());
    let input = File::open(&opts.input).map_err(|e| format!("open input: {e}"))?;
    let mut reader = BufReader::with_capacity(1 << 20, input);
    let mut line: Vec<u8> = Vec::with_capacity(256);
    let mut line_index: u64 = 0;
    loop {
        line.clear();
        let read = match reader.read_until(b'\n', &mut line) {
            Ok(n) => n,
            Err(e) => {
                run_result = Err(format!("read input: {e}"));
                break;
            }
        };
        if read == 0 {
            break;
        }
        let mut end = line.len();
        while end > 0 && matches!(line[end - 1], b'\n' | b'\r') {
            end -= 1;
        }
        if end == 0 {
            continue;
        }
        if line_index < start_offset {
            line_index += 1;
            continue;
        }
        let sample = line_index % 16 == 0;
        let at = if sample { Some(Instant::now()) } else { None };
        let ev = match event::parse(&line[..end]) {
            Ok(ev) => ev,
            Err(e) => {
                run_result = Err(e);
                break;
            }
        };
        line_index += 1;
        let accepted = match state.apply(&ev, &mut emitted) {
            Ok(accepted) => accepted,
            Err(e) => {
                run_result = Err(e);
                break;
            }
        };
        if accepted {
            if let Some(at) = at {
                lat_samples.push(at.elapsed().as_micros().min(u32::MAX as u128) as u32);
            }
        }
        if checkpoint_every > 0 && line_index % checkpoint_every == 0 {
            let t0 = Instant::now();
            state.ctr.checkpoints += 1;
            let (chunks, rows_total) = emitted.snapshot();
            let job = CheckpointJob {
                state: state.clone(),
                chunks,
                rows_total,
            };
            let send_result = match writer.as_ref() {
                Some(writer) => writer.send(job),
                None => Ok(()),
            };
            let pause_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
            if let Err(e) = send_result {
                run_result = Err(e);
                break;
            }
            pauses_us.push(pause_us);
        }
    }

    // Every queued checkpoint is committed before the input error (if any) is
    // reported, matching the original synchronous engine's message ordering.
    let writer_result = match writer {
        Some(writer) => writer.finish(),
        None => Ok(()),
    };
    run_result?;
    writer_result?;

    state.close_all(&mut emitted);
    let mut rows = emitted.take_rows();
    rows.sort_unstable_by_key(|a| (a.w, a.k, a.os, a.p));
    output::write_rows(&opts.output, &rows)?;

    let elapsed = start.elapsed();
    let elapsed_ms = elapsed.as_millis() as u64;
    let events_read = state.ctr.events_read;
    let throughput = if elapsed.as_secs_f64() > 0.0 {
        events_read as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let lat: Vec<u64> = lat_samples.iter().map(|v| u64::from(*v)).collect();
    let late_by: Vec<String> = state.late_by.iter().map(|v| v.to_string()).collect();
    let json = format!(
        "{{\"events_read\":{},\"duplicates\":{},\"late_dropped\":{},\"late_by_partition\":[{}],\"join_rows\":{},\"unmatched_orders\":{},\"unmatched_payments\":{},\"checkpoints\":{},\"elapsed_ms\":{},\"throughput_events_per_sec\":{:.1},\"join_latency_p99_ms\":{:.3},\"checkpoint_pause_p99_ms\":{:.3},\"peak_rss_kb\":{}}}\n",
        events_read,
        state.ctr.duplicates,
        state.ctr.late_dropped,
        late_by.join(","),
        state.ctr.join_rows,
        state.ctr.unmatched_orders,
        state.ctr.unmatched_payments,
        state.ctr.checkpoints,
        elapsed_ms,
        throughput,
        p99_f64(&lat),
        p99_f64(&pauses_us),
        peak_rss_kb()
    );
    fs::write(&opts.metrics, json).map_err(|e| format!("write metrics: {e}"))?;
    Ok(())
}
