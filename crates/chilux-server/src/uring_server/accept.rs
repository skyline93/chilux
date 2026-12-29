//! Accepting connections on the ring and attaching them to the worker.

use super::*;

pub enum AcceptListener {
    /// A TCP listener.
    Tcp(std::net::TcpListener),
    /// A Unix domain socket listener, with the path it was bound to.
    Unix(std::os::unix::net::UnixListener, String),
}

impl AcceptListener {
    /// The file descriptor behind the listener.
    pub fn as_raw_fd(&self) -> RawFd {
        match self {
            Self::Tcp(listener) => listener.as_raw_fd(),
            Self::Unix(listener, _) => listener.as_raw_fd(),
        }
    }
}

impl Server {
    pub(super) fn arm_accept(&mut self) {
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

    pub(super) fn on_accept(&mut self, result: i32, flags: u32, index: usize) {
        self.accept_armed[index] = cqueue::more(flags);
        if result < 0 {
            let err = io::Error::from_raw_os_error(-result);
            match err.raw_os_error() {
                // A single connection failed: the multishot accept may still be armed or may have been ended by the kernel; re-arm next round.
                Some(libc::ECONNABORTED) | Some(libc::EINTR) | Some(libc::EAGAIN) => {}
                // Re-arming would only spin; stop accepting and leave a log line.
                Some(libc::EBADF) | Some(libc::EINVAL) | Some(libc::ENOTSOCK)
                | Some(libc::EMFILE) | Some(libc::ENFILE) => {
                    eprintln!("chilux: io_uring accept stopped: {err}");
                    self.accept_disabled[index] = true;
                }
                _ => eprintln!("chilux: io_uring accept: {err}"),
            }
            return;
        }
        if let Err(err) = self.attach_fd(result, index) {
            eprintln!("chilux: dropping accepted connection: {err}");
        }
    }

    /// Turn a new fd returned by the kernel into a connection.
    pub(super) fn attach_fd(&mut self, fd: RawFd, index: usize) -> io::Result<()> {
        let unix = matches!(self.listeners.get(index), Some(AcceptListener::Unix(..)));
        if unix {
            // SAFETY: fd is the new fd returned by AcceptMulti; ownership transfers here.
            let stream = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd) };
            stream.set_nonblocking(true)?;
            // SAFETY: fd is valid; only close-on-exec is set.
            unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
            let stream = crate::stream::Stream::Unix(mio::net::UnixStream::from_std(stream));
            let local = stream.local();
            return self.attach(stream, 0, "unix".to_owned(), local);
        }
        // SAFETY: fd is the new fd returned by AcceptMulti; ownership transfers here.
        let stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
        stream.set_nonblocking(true)?;
        // SAFETY: fd is valid; only close-on-exec is set.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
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
        self.attach(
            crate::stream::Stream::Tcp(TcpStream::from_std(stream)),
            0,
            peer,
            local,
        )
    }

    pub(super) fn drain_inbox(&mut self) {
        let Some(inbox) = self.inbox.take() else {
            return;
        };
        while let Ok(conn) = inbox.try_recv() {
            if let Err(err) = self.attach(conn.stream, conn.id, conn.peer, conn.local) {
                eprintln!("chilux: dropping accepted connection: {err}");
            }
        }
        self.inbox = Some(inbox);
    }

    /// The client identifier comes from the server-wide registry, so the
    /// acceptor's local numbering is not used here.
    pub(super) fn attach(
        &mut self,
        stream: crate::stream::Stream,
        _id: u64,
        peer: String,
        local: String,
    ) -> io::Result<()> {
        if !self.db.try_connection_opened() {
            let _ = stream.shutdown(Shutdown::Both);
            return Ok(());
        }
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None => {
                self.clients.push(None);
                self.clients.len() - 1
            }
        };
        let fd = stream.as_raw_fd();
        let entry = self.db.clients().register(
            peer.clone(),
            local.clone(),
            fd,
            evloop::Waker::Uring(self.waker),
            self.db.now_ms(),
        );
        let id = entry.id;
        let mut ctx = ConnCtx::new(id, peer, local);
        ctx.fd = fd;
        // The origin follows this connection's writes into the replication
        // stream, so the client can learn where its own write ended.
        ctx.origin = Some(Arc::new(crate::wait::WriteOrigin::new(self.db.waits())));
        self.clients[idx] = Some(Client {
            stream,
            fd,
            conn: Conn::new(&self.net),
            ctx,
            out: Vec::new(),
            send_off: 0,
            send_inflight: false,
            recv_armed: false,
            closing: false,
            rd_shutdown: false,
            replica: None,
            replica_id: 0,
            entry: Some(entry),
        });
        self.open_clients += 1;
        self.maybe_arm_recv(idx);
        Ok(())
    }
}
