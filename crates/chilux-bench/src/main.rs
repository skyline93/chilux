//! `chilux-bench` — built-in micro-benchmark client.
//!
//! Division of labor with `bench/run.sh`:
//! - `bench/run.sh` covers **end-to-end** comparison (memtier / redis-benchmark
//!   against the server) and answers "how much faster than Redis";
//! - `chilux-bench` covers **component-level** costs (parsing, encoding, table
//!   lookup, message round trips) and answers "how many cycles each stage takes",
//!   for line-by-line comparison with the budget table.

use std::process::ExitCode;

const USAGE: &str = "\
chilux-bench — built-in micro-benchmarks

usage: chilux-bench <SCENARIO> [OPTIONS]

SCENARIO (planned, not yet implemented):
  ping-pong     cross-core message round-trip latency
  parse         cost of parsing one command
  encode        cost of encoding one reply
  lookup        hash table lookup cost

This is a skeleton; no scenario is implemented yet.
";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("--help" | "-h") | None => {
            print!("{USAGE}");
            ExitCode::SUCCESS
        }
        Some(other) => {
            eprintln!("chilux-bench: scenario `{other}` is not implemented yet");
            eprintln!("run `chilux-bench --help` for the planned scenario list");
            ExitCode::from(2)
        }
    }
}
