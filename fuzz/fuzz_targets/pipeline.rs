#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let sharded = data.first().copied().unwrap_or(0) & 1 == 1;
    chilux_fuzz::pipeline_bytes(data, sharded);
});
