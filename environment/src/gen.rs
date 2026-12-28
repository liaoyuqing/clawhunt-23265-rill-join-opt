//! Deterministic synthetic event stream generator.
//!
//! The stream contains order/payment event pairs sharing a key. Keys are drawn
//! from a hot pool most of the time (Zipf-like) and from a long tail otherwise.
//! Roughly 20 percent of events carry an older event time than their neighbours.
//! Amounts, partition choice and out-of-order jitter all come from one seeded
//! splitmix64 stream, so a given (seed, events, partitions, windows, hot bps)
//! tuple always produces byte-identical output.

use std::fs::File;
use std::io::{BufWriter, Write};

pub struct GenOpts {
    pub seed: u64,
    pub events: u64,
    pub partitions: u32,
    pub out: String,
    pub hot_partition_bps: u32,
    pub windows: u64,
}

struct Rng {
    state: u64,
}

impl Rng {
    fn new(seed: u64) -> Self {
        Rng {
            state: seed.wrapping_add(0x9E37_79B9_7F4A_7C15),
        }
    }
    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next_u64() % n
        }
    }
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

const BASE_TS: i64 = 1_700_000_010_000; // multiple of 30_000 ms
const WINDOW_MS: i64 = 30_000;
const HOT_POOL: u64 = 64;
const TAIL_POOL: u64 = 200_000;

fn pick_partition(rng: &mut Rng, partitions: u32, hot_partition_bps: u32) -> u32 {
    if partitions <= 1 {
        return 0;
    }
    let hot = rng.below(10_000) as u32;
    if hot < hot_partition_bps {
        0
    } else {
        rng.below(partitions as u64) as u32
    }
}

fn pick_key(rng: &mut Rng) -> u64 {
    if rng.below(100) < 70 {
        let u = rng.unit();
        let k = (u * u * HOT_POOL as f64) as u64;
        k.min(HOT_POOL - 1)
    } else {
        let u = rng.unit();
        let k = (u * u * u * TAIL_POOL as f64) as u64 + HOT_POOL;
        k.min(TAIL_POOL + HOT_POOL - 1)
    }
}

fn write_event(
    out: &mut BufWriter<File>,
    side: char,
    p: u32,
    q: u64,
    t: i64,
    k: u64,
    a: i64,
) -> std::io::Result<()> {
    writeln!(
        out,
        "{{\"s\":\"{}\",\"p\":{},\"q\":{},\"t\":{},\"k\":{},\"a\":{}}}",
        side, p, q, t, k, a
    )
}

pub fn generate(opts: &GenOpts) -> Result<(), String> {
    if opts.partitions == 0 {
        return Err("partitions must be >= 1".to_string());
    }
    if opts.windows == 0 {
        return Err("windows must be >= 1".to_string());
    }
    if opts.hot_partition_bps > 10_000 {
        return Err("hot-partition-bps must be in 0..=10000".to_string());
    }
    if let Some(parent) = std::path::Path::new(&opts.out).parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| format!("create dir: {e}"))?;
        }
    }
    let file = File::create(&opts.out).map_err(|e| format!("create output: {e}"))?;
    let mut out = BufWriter::with_capacity(1 << 20, file);
    let mut rng = Rng::new(opts.seed);
    let pairs = opts.events / 2;
    let pairs_per_window = (pairs / opts.windows).max(1);
    let mut next_seq = vec![0u64; opts.partitions as usize];
    let mut last_used: Option<(u32, i64, u64)> = None;

    for j in 0..pairs {
        let tape = (j / pairs_per_window) as i64;
        let within = j % pairs_per_window;
        let base = BASE_TS + tape * WINDOW_MS;
        let step = (28_000 / pairs_per_window).max(1) as i64;
        let slot = base + (within as i64) * step;
        let k = pick_key(&mut rng);
        let p_order = pick_partition(&mut rng, opts.partitions, opts.hot_partition_bps);
        let p_pay = pick_partition(&mut rng, opts.partitions, opts.hot_partition_bps);
        let mut t_order = slot + rng.below(500) as i64;
        let mut t_pay = slot + 500 + rng.below(800) as i64;
        if rng.below(100) < 20 {
            t_order -= (1 + rng.below(20_000)) as i64;
        }
        if rng.below(100) < 20 {
            t_pay -= (1 + rng.below(20_000)) as i64;
        }
        let a_order = 1 + rng.below(500_000) as i64;
        let a_pay = 1 + rng.below(500_000) as i64;
        let pay_first = rng.below(100) < 30;
        // Sequence numbers increase strictly per partition in file order.
        let (q_pay, q_order) = if pay_first {
            let qp = next_seq[p_pay as usize];
            next_seq[p_pay as usize] += 1;
            let qo = next_seq[p_order as usize];
            next_seq[p_order as usize] += 1;
            (qp, qo)
        } else {
            let qo = next_seq[p_order as usize];
            next_seq[p_order as usize] += 1;
            let qp = next_seq[p_pay as usize];
            next_seq[p_pay as usize] += 1;
            (qp, qo)
        };
        if pay_first {
            write_event(&mut out, 'p', p_pay, q_pay, t_pay, k, a_pay).map_err(|e| e.to_string())?;
            write_event(&mut out, 'o', p_order, q_order, t_order, k, a_order)
                .map_err(|e| e.to_string())?;
        } else {
            write_event(&mut out, 'o', p_order, q_order, t_order, k, a_order)
                .map_err(|e| e.to_string())?;
            write_event(&mut out, 'p', p_pay, q_pay, t_pay, k, a_pay).map_err(|e| e.to_string())?;
        }
        last_used = Some((p_pay, t_pay, k));
    }

    if opts.events % 2 == 1 {
        let (p, t, k) = match last_used {
            Some((p, t, _)) => (p, t + 1, pick_key(&mut rng)),
            None => (0, BASE_TS, pick_key(&mut rng)),
        };
        let q = next_seq[p as usize];
        next_seq[p as usize] += 1;
        let a = 1 + rng.below(500_000) as i64;
        write_event(&mut out, 'o', p, q, t, k, a).map_err(|e| e.to_string())?;
    }
    out.flush().map_err(|e| e.to_string())?;
    out.get_ref().sync_all().map_err(|e| e.to_string())?;
    Ok(())
}
