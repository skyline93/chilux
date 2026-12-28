//! The submission ring, the completion queue wrapper and the loop statistics.

use super::*;

#[derive(Default)]
pub(super) struct LoopStats {
    pub(super) calls: u64,
    pub(super) ns: u64,
    pub(super) empty: u64,
    pub(super) empty_ns: u64,
}

impl LoopStats {
    pub(super) fn record(&mut self, ns: u64, empty: bool) {
        self.calls += 1;
        self.ns += ns;
        if empty {
            self.empty += 1;
            self.empty_ns += ns;
        }
    }

    pub(super) fn get(&self) -> (u64, u64, u64, u64) {
        (self.calls, self.ns, self.empty, self.empty_ns)
    }
}

/// Ring plus submission backlog. When the SQ is full (extreme concurrency), SQEs stay in `pending` and are pushed next round.
pub(super) struct Ring {
    pub(super) ring: IoUring,
    pub(super) pending: VecDeque<squeue::Entry>,
}

impl Ring {
    pub(super) fn new(entries: u32) -> io::Result<Self> {
        // COOP_TASKRUN (5.19+) keeps the kernel from interrupting this task while it runs in
        // userspace, saving an IPI. Kernels that reject the flag fall back to a plain ring;
        // multishot recv requires 6.0+ anyway.
        let ring = IoUring::builder()
            .setup_coop_taskrun()
            .build(entries)
            .or_else(|_| IoUring::new(entries))?;
        Ok(Self {
            ring,
            pending: VecDeque::new(),
        })
    }

    pub(super) fn push(&mut self, entry: squeue::Entry) {
        self.pending.push_back(entry);
        self.flush();
    }

    pub(super) fn flush(&mut self) {
        while let Some(entry) = self.pending.front() {
            let pushed = {
                let mut sq = self.ring.submission();
                // SAFETY: the entry stays in the submission queue until the next `sync` /
                // submit; the SQE is only copied into the shared ring and holds no reference.
                unsafe { sq.push(entry) }.is_ok()
            };
            if !pushed {
                // SQ full: submit what is already queued to make room, then continue.
                self.ring.submission().sync();
                if self.ring.submitter().submit().is_err() {
                    return;
                }
                continue;
            }
            self.ring.submission().sync();
            self.pending.pop_front();
        }
    }

    /// Wait for at least one completion. `EBUSY` (completion queue full) returns `Ok` so the caller can drain the CQ first.
    pub(super) fn wait_one(&mut self) -> io::Result<()> {
        self.flush();
        loop {
            match self.ring.submitter().submit_and_wait(1) {
                Ok(_) => return Ok(()),
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) if err.raw_os_error() == Some(libc::EBUSY) => return Ok(()),
                Err(err) => return Err(err),
            }
        }
    }

    pub(super) fn next(&mut self) -> Option<(u64, i32, u32)> {
        self.ring
            .completion()
            .next()
            .map(|c| (c.user_data(), c.result(), c.flags()))
    }
}
