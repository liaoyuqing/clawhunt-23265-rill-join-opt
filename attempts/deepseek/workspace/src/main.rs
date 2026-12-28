//! Rill command line entry point.
//!
//! Subcommands:
//!   rill gen  --seed S --events N --partitions P --out FILE [--hot-partition-bps B] [--windows W]
//!   rill run  --input FILE --output FILE --metrics FILE [--partitions P]
//!             [--window-ms MS] [--lateness-ms MS]
//!             [--checkpoint-dir DIR] [--checkpoint-every N]

mod checkpoint;
mod engine;
mod event;
mod gen;
mod output;
mod state;

fn flag(args: &[String], name: &str) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == name {
            return args.get(i + 1).cloned();
        }
        i += 1;
    }
    None
}

fn required(args: &[String], name: &str) -> String {
    match flag(args, name) {
        Some(v) => v,
        None => {
            eprintln!("missing required flag {name}");
            std::process::exit(2);
        }
    }
}

fn number<T: std::str::FromStr>(args: &[String], name: &str, default: T) -> T {
    match flag(args, name) {
        Some(v) => match v.parse::<T>() {
            Ok(n) => n,
            Err(_) => {
                eprintln!("invalid value for {name}: {v}");
                std::process::exit(2);
            }
        },
        None => default,
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rest: &[String] = if args.len() > 2 { &args[2..] } else { &[] };
    match args.get(1).map(|s| s.as_str()) {
        Some("gen") => {
            let opts = gen::GenOpts {
                seed: number(rest, "--seed", 1u64),
                events: number(rest, "--events", 100_000u64),
                partitions: number(rest, "--partitions", 3u32),
                out: required(rest, "--out"),
                hot_partition_bps: number(rest, "--hot-partition-bps", 0u32),
                windows: number(rest, "--windows", 100u64),
            };
            if let Err(e) = gen::generate(&opts) {
                eprintln!("gen failed: {e}");
                std::process::exit(2);
            }
        }
        Some("run") => {
            let opts = engine::RunOpts {
                input: required(rest, "--input"),
                output: required(rest, "--output"),
                metrics: required(rest, "--metrics"),
                partitions: number(rest, "--partitions", 3u32),
                window_ms: number(rest, "--window-ms", 30_000i64),
                lateness_ms: number(rest, "--lateness-ms", 5_000i64),
                checkpoint_dir: flag(rest, "--checkpoint-dir"),
                checkpoint_every: number(rest, "--checkpoint-every", 0u64),
            };
            if let Err(e) = engine::run(&opts) {
                eprintln!("run failed: {e}");
                std::process::exit(2);
            }
        }
        _ => {
            eprintln!("usage: rill <gen|run> [flags]");
            std::process::exit(2);
        }
    }
}
