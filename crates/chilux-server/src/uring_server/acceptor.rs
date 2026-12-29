//! The shared-mode acceptor: the single thread that accepts and hands
//! connections to the workers.

use super::*;

/// Acceptor for shared mode: the sole acceptor, round-robining connections to worker threads.
///
/// Same semantics as the readiness backend's acceptor, except accept and shutdown wakeups both go through io_uring.
pub struct Acceptor {
    ring: Ring,
    listeners: Vec<AcceptListener>,
    routes: Vec<(crossbeam_channel::Sender<NewConn>, evloop::Waker)>,
    net: NetConfig,
    waker: uring::Waker,
    accept_armed: Vec<bool>,
    accept_disabled: Vec<bool>,
    wake_armed: bool,
    next: usize,
    ids: Vec<u64>,
}

impl Acceptor {
    /// `listener` is bound by the calling thread; `waker` is used for shutdown: `Acceptor` waits on it itself.
    pub fn new(
        listeners: Vec<AcceptListener>,
        routes: Vec<(crossbeam_channel::Sender<NewConn>, evloop::Waker)>,
        net: NetConfig,
        waker: uring::Waker,
    ) -> io::Result<Self> {
        let ids = vec![1u64; routes.len()];
        let count = listeners.len();
        Ok(Self {
            ring: Ring::new(64)?,
            listeners,
            routes,
            net,
            waker,
            accept_armed: vec![false; count],
            accept_disabled: vec![false; count],
            wake_armed: false,
            next: 0,
            ids,
        })
    }

    pub fn run(&mut self) -> io::Result<()> {
        self.arm_accept();
        self.arm_wake();
        loop {
            self.ring.wait_one()?;
            while let Some((user_data, result, flags)) = self.ring.next() {
                match user_data >> 56 {
                    OP_ACCEPT => {
                        let index = (user_data & 0xffff_ffff) as usize;
                        self.on_accept(result, flags, index);
                    }
                    OP_WAKE => {
                        let _ = self.waker.drain();
                        self.wake_armed = false;
                        if crate::shared::shutdown_flag().load(Ordering::Acquire) {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            if self.accept_armed.iter().any(|armed| !armed) {
                self.arm_accept();
            }
            if !self.wake_armed {
                self.arm_wake();
            }
        }
    }

    fn arm_accept(&mut self) {
        for index in 0..self.listeners.len() {
            if self.accept_armed[index] || self.accept_disabled[index] {
                continue;
            }
            let fd = self.listeners[index].as_raw_fd();
            let entry = opcode::AcceptMulti::new(types::Fd(fd))
                .build()
                .user_data(ud(OP_ACCEPT, index));
            self.accept_armed[index] = true;
            self.ring.push(entry);
        }
    }

    fn arm_wake(&mut self) {
        let entry = opcode::PollAdd::new(types::Fd(self.waker.raw_fd()), libc::POLLIN as u32)
            .build()
            .user_data(ud(OP_WAKE, 0));
        self.wake_armed = true;
        self.ring.push(entry);
    }

    fn on_accept(&mut self, result: i32, flags: u32, index: usize) {
        self.accept_armed[index] = cqueue::more(flags);
        if result < 0 {
            let err = io::Error::from_raw_os_error(-result);
            match err.raw_os_error() {
                Some(libc::ECONNABORTED) | Some(libc::EINTR) | Some(libc::EAGAIN) => {}
                Some(libc::EBADF) | Some(libc::EINVAL) | Some(libc::ENOTSOCK)
                | Some(libc::EMFILE) | Some(libc::ENFILE) => {
                    eprintln!("chilux: io_uring accept stopped: {err}");
                    self.accept_disabled[index] = true;
                }
                _ => eprintln!("chilux: io_uring accept: {err}"),
            }
            return;
        }

        let unix = matches!(self.listeners.get(index), Some(AcceptListener::Unix(..)));
        if unix {
            // SAFETY: fd is the new fd returned by AcceptMulti.
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(result) };
            if stream.set_nonblocking(true).is_err() {
                return; // drop closes the fd
            }
            // SAFETY: fd is valid; only close-on-exec is set.
            unsafe { libc::fcntl(result, libc::F_SETFD, libc::FD_CLOEXEC) };
            let stream = crate::stream::Stream::Unix(mio::net::UnixStream::from_std(stream));
            let local = stream.local();
            let peer = match self.listeners.get(index) {
                Some(AcceptListener::Unix(_, path)) => path.clone(),
                _ => "unix".to_owned(),
            };
            let worker = self.next;
            let conn = NewConn {
                stream,
                id: ((worker as u64) << 32) | self.ids[worker],
                peer,
                local,
            };
            self.ids[worker] = self.ids[worker].wrapping_add(1);
            self.next = (self.next + 1) % self.routes.len();
            let (tx, waker) = &self.routes[worker];
            if tx.send(conn).is_ok() {
                let _ = waker.wake();
            }
            return;
        }
        // SAFETY: fd is the new fd returned by AcceptMulti.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(result) };
        if stream.set_nonblocking(true).is_err() {
            return; // drop closes the fd
        }
        // SAFETY: fd is valid; only close-on-exec is set.
        unsafe { libc::fcntl(result, libc::F_SETFD, libc::FD_CLOEXEC) };
        if self.net.tcp_nodelay {
            let _ = stream.set_nodelay(true);
        }
        let peer = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();
        let local = stream
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default();

        let worker = self.next;
        let conn = NewConn {
            stream: crate::stream::Stream::Tcp(TcpStream::from_std(stream)),
            id: ((worker as u64) << 32) | self.ids[worker],
            peer,
            local,
        };
        self.ids[worker] = self.ids[worker].wrapping_add(1);
        self.next = (self.next + 1) % self.routes.len();

        let (tx, waker) = &self.routes[worker];
        if tx.send(conn).is_ok() {
            let _ = waker.wake();
        }
    }
}
