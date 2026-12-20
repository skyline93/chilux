//! Measure the cost of various `kevent64` calls on this machine to decide whether and how the event loop should spin.
//!
//! ```text
//! cargo run --release -p chilux-server --example kq_bench
//! ```

// Only measures kevent64 on macOS; compiles to an empty example on Linux.
#![cfg_attr(not(target_os = "macos"), allow(unused_imports, dead_code))]

use std::io::{Read, Write};
use std::mem;
use std::net::{TcpListener, TcpStream};
use std::os::unix::io::AsRawFd;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

#[cfg(target_os = "macos")]
unsafe fn kevent(
    kq: i32,
    changes: &mut [libc::kevent64_s],
    events: &mut [libc::kevent64_s],
    timeout: Option<libc::timespec>,
) -> i32 {
    unsafe {
        libc::kevent64(
            kq,
            changes.as_mut_ptr(),
            changes.len() as i32,
            events.as_mut_ptr(),
            events.len() as i32,
            0,
            timeout
                .as_ref()
                .map_or(ptr::null(), |t| t as *const libc::timespec),
        )
    }
}

#[cfg(target_os = "macos")]
fn register(kq: i32, fd: i32) {
    let mut ev: libc::kevent64_s = unsafe { mem::zeroed() };
    ev.ident = fd as u64;
    ev.filter = libc::EVFILT_READ;
    ev.flags = libc::EV_ADD;
    let mut out: [libc::kevent64_s; 8] = unsafe { mem::zeroed() };
    // A change list still needs a zero timeout, or the call blocks forever when there are no events.
    let zero = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let n = unsafe { kevent(kq, std::slice::from_mut(&mut ev), &mut out, Some(zero)) };
    assert!(n >= 0, "register failed");
}

#[cfg(target_os = "macos")]
fn main() {
    let kq = unsafe { libc::kqueue() };
    assert!(kq >= 0);

    let mut events: [libc::kevent64_s; 64] = unsafe { mem::zeroed() };
    let zero = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };

    // 1) Empty kqueue, zero timeout.
    let n = 200_000;
    let t0 = Instant::now();
    for _ in 0..n {
        let r = unsafe { kevent(kq, &mut [], &mut events, Some(zero)) };
        core::hint::black_box(r);
    }
    println!(
        "empty kq, timeout 0      : {:>6.2} µs/call",
        t0.elapsed().as_nanos() as f64 / n as f64 / 1000.0
    );

    // 2) Register 11 idle sockets, zero timeout.
    let _listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = _listener.local_addr().unwrap();
    let mut clients = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..11 {
        let c = TcpStream::connect(addr).unwrap();
        let (s, _) = _listener.accept().unwrap();
        s.set_nonblocking(true).unwrap();
        register(kq, s.as_raw_fd());
        clients.push(c);
        servers.push(s);
    }
    let t0 = Instant::now();
    for _ in 0..n {
        let r = unsafe { kevent(kq, &mut [], &mut events, Some(zero)) };
        core::hint::black_box(r);
    }
    println!(
        "11 idle fds, timeout 0   : {:>6.2} µs/call",
        t0.elapsed().as_nanos() as f64 / n as f64 / 1000.0
    );

    // 3) Zero-timeout calls with an event available: write 640 bytes first, then drain the events.
    for c in &mut clients {
        c.write_all(&[b'y'; 640]).unwrap();
    }
    let mut sink = [0u8; 4096];
    let t0 = Instant::now();
    for _ in 0..n {
        let r = unsafe { kevent(kq, &mut [], &mut events, Some(zero)) };
        core::hint::black_box(r);
        for s in &mut servers {
            while s.read(&mut sink).unwrap_or(0) > 0 {}
        }
    }
    println!(
        "11 fds, one ready, 0     : {:>6.2} µs/call",
        t0.elapsed().as_nanos() as f64 / n as f64 / 1000.0
    );

    // 4) Being woken after sleeping 1µs vs. waiting out a 1µs timeout.
    let t0 = Instant::now();
    let n_sleep = 20_000;
    for _ in 0..n_sleep {
        let ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 1_000,
        };
        let r = unsafe { kevent(kq, &mut [], &mut events, Some(ts)) };
        core::hint::black_box(r);
    }
    println!(
        "11 idle fds, 1µs timeout : {:>6.2} µs/call",
        t0.elapsed().as_nanos() as f64 / n_sleep as f64 / 1000.0
    );

    // 5) Wakeup latency: one thread blocks in kevent64 while another writes 640 bytes every ~200µs.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let mut c = clients[0].try_clone().unwrap();
        let stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            let buf = [b'x'; 640];
            while !stop.load(Ordering::Relaxed) {
                let _ = c.write_all(&buf);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        })
    };
    let n_wake = 5_000;
    let mut total = std::time::Duration::ZERO;
    let mut max = std::time::Duration::ZERO;
    for _ in 0..n_wake {
        let t = Instant::now();
        let r = unsafe { kevent(kq, &mut [], &mut events, None) };
        let dt = t.elapsed();
        total += dt;
        max = max.max(dt);
        core::hint::black_box(r);
        // Drain it so the next call blocks.
        let mut sink = [0u8; 4096];
        while servers[0].read(&mut sink).unwrap_or(0) > 0 {}
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    println!(
        "sleep→wake (blocking)    : {:>6.2} µs/call avg, max {:>6.2} µs",
        total.as_nanos() as f64 / n_wake as f64 / 1000.0,
        max.as_nanos() as f64 / 1000.0
    );
}

#[cfg(not(target_os = "macos"))]
fn main() {
    eprintln!("kq_bench only measures kevent64 on macOS");
}
