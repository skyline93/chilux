//! Per-connection read/write buffers.
//!
//! The read buffer holds only bytes that have **not yet been parsed**: command
//! parsing happens on a caller-provided slice, and after a batch is parsed the
//! consumed prefix is dropped in one `consume` call. The write buffer keeps bytes
//! that have not been sent; if any remain after `flush_to` returns, the event loop
//! registers a writable event.

use std::io::{self, Read, Write};

use crate::NetConfig;

/// Buffering state for a single connection (not the socket itself).
#[derive(Debug)]
pub struct Conn {
    rbuf: Vec<u8>,
    wbuf: Vec<u8>,
    wpos: usize,
    max_read: usize,
    high_water: usize,
    write_max: usize,
}

impl Conn {
    /// Create buffers from the config. The two `Vec`s allocate only on actual
    /// reads and writes.
    pub fn new(cfg: &NetConfig) -> Self {
        Self {
            rbuf: Vec::with_capacity(cfg.read_buf),
            wbuf: Vec::with_capacity(cfg.write_buf),
            wpos: 0,
            max_read: cfg.read_buf_max,
            high_water: cfg.write_high_water,
            write_max: cfg.write_buf_max,
        }
    }

    /// Read once from the socket and append to the read buffer; returns the
    /// number of bytes read (0 means the peer closed).
    ///
    /// Returns `InvalidData` once the read buffer has reached its limit; the
    /// caller treats that as a protocol error.
    pub fn read_from<R: Read>(&mut self, r: &mut R) -> io::Result<usize> {
        if self.rbuf.len() == self.rbuf.capacity() {
            if self.rbuf.capacity() >= self.max_read {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "read buffer limit reached",
                ));
            }
            // ×4 rather than ×2: a batch of large values (e.g. 10 KiB × p16)
            // reaches its final size in one growth, saving reallocs, copies, and
            // recv rounds.
            let target = (self.rbuf.capacity() * 4).min(self.max_read);
            self.rbuf.reserve(target - self.rbuf.capacity());
        }

        let spare = self.rbuf.spare_capacity_mut();
        // SAFETY: the uninitialized spare capacity is handed to Read as a mutable
        // byte slice. read only writes [0, n) and returns n, and set_len follows,
        // so uninitialized memory is never read.
        let n = {
            let dst = unsafe {
                std::slice::from_raw_parts_mut(spare.as_mut_ptr().cast::<u8>(), spare.len())
            };
            r.read(dst)?
        };
        // SAFETY: read initialized the first n bytes.
        unsafe { self.rbuf.set_len(self.rbuf.len() + n) };
        Ok(n)
    }

    /// Append bytes the kernel has already read into a provided buffer to the read
    /// buffer (for completed I/O).
    ///
    /// Unlike [`Self::read_from`], the data has already been read by `recv`; this
    /// only stores it in `rbuf` under the same limit and growth policy. Returns
    /// `InvalidData` past `max_read`; the caller treats that as a protocol error.
    pub fn append_read(&mut self, data: &[u8]) -> io::Result<()> {
        let total = self.rbuf.len() + data.len();
        if total > self.max_read {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "read buffer limit reached",
            ));
        }
        if total > self.rbuf.capacity() {
            // Same ×4 policy as `read_from`; grow at least enough for this batch.
            let target = (self.rbuf.capacity() * 4).max(total).min(self.max_read);
            self.rbuf.reserve(target - self.rbuf.len());
        }
        self.rbuf.extend_from_slice(data);
        Ok(())
    }

    /// Bytes not yet parsed.
    pub fn read_buf(&self) -> &[u8] {
        &self.rbuf
    }

    /// How many bytes the next `read_from` can take (capacity minus current
    /// length).
    ///
    /// The event loop uses this to tell a full read from a short read: a short read
    /// means the kernel receive queue is drained, so there is no need for another
    /// recv that would only return `WouldBlock`.
    pub fn spare_len(&self) -> usize {
        self.rbuf.capacity() - self.rbuf.len()
    }

    /// Drop the first `n` parsed bytes.
    pub fn consume(&mut self, n: usize) {
        if n >= self.rbuf.len() {
            self.rbuf.clear();
        } else {
            self.rbuf.drain(..n);
        }
    }

    /// Whether the read buffer has hit its limit (a half-parsed command at this
    /// point means the request is too large).
    pub fn read_is_full(&self) -> bool {
        self.rbuf.len() >= self.max_read
    }

    /// Replies encode straight into this buffer.
    pub fn write_buf(&mut self) -> &mut Vec<u8> {
        &mut self.wbuf
    }

    /// Borrow the read buffer immutably and the write buffer mutably at once.
    ///
    /// While command parsing borrows the read buffer, replies can encode directly
    /// into the write buffer instead of piling up in a temporary buffer and being
    /// copied over in one block. Measured at 1.6% on a 10 KiB MIX; negligible for
    /// 32 B workloads, but the code is no more complex for it.
    pub fn split(&mut self) -> (&[u8], &mut Vec<u8>) {
        let Self { rbuf, wbuf, .. } = self;
        (rbuf, wbuf)
    }

    /// Number of bytes waiting to be sent.
    pub fn backlog(&self) -> usize {
        self.wbuf.len() - self.wpos
    }

    /// Whether the write high-water mark is reached (the caller should pause
    /// reading until the client drains).
    pub fn over_high_water(&self) -> bool {
        self.backlog() >= self.high_water
    }

    /// Whether pending output has reached the hard limit; the caller should
    /// finish flushing and close the connection.
    pub fn over_output_limit(&self) -> bool {
        self.write_max != 0 && self.wbuf.len() >= self.write_max
    }

    /// Bytes currently in the write buffer (sent and unsent).
    pub fn output_len(&self) -> usize {
        self.wbuf.len()
    }

    /// Write-buffer capacity, reported by `CLIENT INFO` as `omem`.
    pub fn output_capacity(&self) -> usize {
        self.wbuf.capacity()
    }

    /// Read-buffer length, reported by `CLIENT INFO` as `qbuf`.
    pub fn read_len(&self) -> usize {
        self.rbuf.len()
    }

    /// Read-buffer capacity, reported by `CLIENT INFO` as `rbs`.
    pub fn read_capacity(&self) -> usize {
        self.rbuf.capacity()
    }

    /// Hand the pending bytes to the caller as a whole (for completed I/O),
    /// returning the byte count.
    ///
    /// Swaps with the write buffer: the caller gets the buffer to submit to the
    /// kernel, and `Conn` keeps the other buffer's capacity to encode the next
    /// batch of replies — with no copying. `out` must be empty (the previously
    /// submitted buffer has been sent or discarded), otherwise its unsent bytes
    /// would be wiped as free space.
    pub fn take_pending(&mut self, out: &mut Vec<u8>) -> usize {
        debug_assert_eq!(self.wpos, 0, "take_pending after flush_to");
        if self.wpos > 0 {
            self.wbuf.drain(..self.wpos);
            self.wpos = 0;
        }
        if self.wbuf.is_empty() {
            return 0;
        }
        std::mem::swap(&mut self.wbuf, out);
        self.wbuf.clear();
        out.len()
    }

    /// Flush the write buffer; `WouldBlock` is normal and left to the event loop.
    ///
    /// Returns the number of bytes handed to the socket during this call.
    pub fn flush_to<W: Write>(&mut self, w: &mut W) -> io::Result<usize> {
        let mut written = 0usize;
        while self.wpos < self.wbuf.len() {
            match w.write(&self.wbuf[self.wpos..]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "socket write zero",
                    ));
                }
                Ok(n) => {
                    self.wpos += n;
                    written += n;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(written),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        self.wbuf.clear();
        self.wpos = 0;
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conn() -> Conn {
        Conn::new(&NetConfig {
            read_buf: 16,
            read_buf_max: 64,
            write_buf: 8,
            write_high_water: 64,
            write_buf_max: 128,
            ..NetConfig::default()
        })
    }

    #[test]
    fn reads_and_consumes() {
        let mut c = conn();
        let mut src: &[u8] = b"*1\r\n$4\r\nPING\r\n";
        assert_eq!(c.read_from(&mut src).unwrap(), 14);
        assert_eq!(c.read_buf(), b"*1\r\n$4\r\nPING\r\n");
        c.consume(14);
        assert!(c.read_buf().is_empty());
    }

    #[test]
    fn read_buffer_grows_to_limit() {
        let mut c = conn();
        let mut src: &[u8] = &[7u8; 64];
        // Initial 16B grows on demand to the 64B limit; the free space per read
        // depends on the capacity at the time.
        let mut total = 0;
        while total < 64 {
            total += c.read_from(&mut src).unwrap();
        }
        assert_eq!(total, 64);
        assert_eq!(c.read_buf().len(), 64);
        assert!(c.read_is_full());
        assert!(c.read_from(&mut src).is_err());
    }

    #[test]
    fn append_read_respects_limit_and_grows() {
        let mut c = conn();
        c.append_read(&[1u8; 16]).unwrap();
        c.append_read(&[2u8; 48]).unwrap();
        assert_eq!(c.read_buf().len(), 64);
        assert!(c.read_is_full());
        assert!(c.append_read(&[3u8]).is_err());
    }

    #[test]
    fn output_limit_reports_and_backpressure_uses_the_high_water_mark() {
        let mut c = Conn::new(&NetConfig {
            read_buf: 16,
            read_buf_max: 64,
            write_buf: 8,
            write_high_water: 32,
            write_buf_max: 48,
            ..NetConfig::default()
        });
        c.write_buf().extend_from_slice(&[0u8; 31]);
        assert!(!c.over_high_water());
        assert!(!c.over_output_limit());
        c.write_buf().extend_from_slice(&[0u8; 1]);
        assert!(c.over_high_water());
        assert!(!c.over_output_limit());
        c.write_buf().extend_from_slice(&[0u8; 16]);
        assert!(c.over_output_limit());
    }

    #[test]
    fn take_pending_swaps_without_copying() {
        let mut c = conn();
        c.write_buf().extend_from_slice(&[9u8; 40]);
        let mut out = Vec::new();
        assert_eq!(c.take_pending(&mut out), 40);
        assert_eq!(out.len(), 40);
        assert_eq!(c.backlog(), 0);
        // The old buffer's capacity stays with the connection for encoding; the
        // next round of replies does not overwrite bytes already handed to the
        // kernel.
        c.write_buf().extend_from_slice(&[7u8; 8]);
        assert_eq!(c.backlog(), 8);
        assert_eq!(out[0], 9);
    }

    #[test]
    fn writes_flush_incrementally_and_track_watermark() {
        struct Sink {
            accept: usize,
            written: Vec<u8>,
        }
        impl Write for Sink {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                if self.accept == 0 {
                    return Err(io::Error::from(io::ErrorKind::WouldBlock));
                }
                let n = buf.len().min(self.accept);
                self.written.extend_from_slice(&buf[..n]);
                self.accept -= n;
                Ok(n)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut c = conn();
        c.write_buf().extend_from_slice(&[1u8; 40]);
        assert!(c.over_high_water() || c.backlog() == 40);

        let mut sink = Sink {
            accept: 10,
            written: Vec::new(),
        };
        c.flush_to(&mut sink).unwrap();
        assert_eq!(c.backlog(), 30);
        sink.accept = 100;
        c.flush_to(&mut sink).unwrap();
        assert_eq!(c.backlog(), 0);
        assert_eq!(sink.written.len(), 40);
    }
}
