//! Deterministic fuzz runner.
//!
//! Usage:
//!   chilux-fuzz [--iterations N] [--seed S] [--max-len L]
//!
//! Runs `iterations` random inputs (up to `max-len` bytes each) through the parser,
//! pipeline and command dispatcher. Every failure panics with the input seed and index
//! needed to reproduce.

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut iterations: u64 = 10_000;
    let mut seed: u64 = 0x5EED;
    let mut max_len: usize = 1024;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let value = match args.next() {
            Some(v) => v,
            None => {
                eprintln!("chilux-fuzz: missing value for {arg}");
                return ExitCode::from(2);
            }
        };
        match arg.as_str() {
            "--iterations" => match value.parse() {
                Ok(v) => iterations = v,
                Err(_) => {
                    eprintln!("chilux-fuzz: invalid --iterations value");
                    return ExitCode::from(2);
                }
            },
            "--seed" => match value.parse() {
                Ok(v) => seed = v,
                Err(_) => {
                    eprintln!("chilux-fuzz: invalid --seed value");
                    return ExitCode::from(2);
                }
            },
            "--max-len" => match value.parse() {
                Ok(v) => max_len = v,
                Err(_) => {
                    eprintln!("chilux-fuzz: invalid --max-len value");
                    return ExitCode::from(2);
                }
            },
            other => {
                eprintln!("chilux-fuzz: unknown argument {other}");
                return ExitCode::from(2);
            }
        }
    }

    let bytes = chilux_fuzz::run_many(seed, iterations, max_len);
    println!("chilux-fuzz: {iterations} iterations, seed {seed}, {bytes} input bytes, no panics");
    ExitCode::SUCCESS
}
