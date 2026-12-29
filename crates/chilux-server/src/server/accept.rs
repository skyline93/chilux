//! Accepting connections: the TCP and Unix listeners and attaching a
//! connection to this worker's event loop.

use super::*;

impl Server {
    pub(super) fn accept_ready(&mut self) {
        // As above: take the listener out so the accept loop can use `&mut self`, then put it back.
        let Some(listener) = self.listener.take() else {
            return;
        };
        loop {
            match listener.accept() {
                Ok((stream, peer)) => {
                    let local = stream
                        .local_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_default();
                    if self.net.tcp_nodelay {
                        let _ = stream.set_nodelay(true);
                    }
                    let stream = crate::stream::Stream::Tcp(stream);
                    if !self.attach(stream, 0, peer.to_string(), local) {
                        continue;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        self.listener = Some(listener);
    }

    /// Accept the connections waiting on the Unix domain socket.
    pub(super) fn accept_ready_unix(&mut self) {
        let Some(listener) = self.unix_listener.take() else {
            return;
        };
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    let stream = crate::stream::Stream::Unix(stream);
                    let local = stream.local();
                    let peer = self.unix_path.clone();
                    if !self.attach(stream, 0, peer, local) {
                        continue;
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        self.unix_listener = Some(listener);
    }

    /// Attach a connection to this thread's event loop.
    ///
    /// The client identifier comes from the server-wide registry, so the
    /// acceptor's local numbering is not used here.
    ///
    /// Returns `false` when the connection was rejected (`maxclients`) or no
    /// token is available; the stream is already shut down in that case.
    pub(super) fn attach(&mut self, stream: Stream, _id: u64, peer: String, local: String) -> bool {
        if !self.db.try_connection_opened() {
            let _ = stream.shutdown(Shutdown::Both);
            return false;
        }
        let token = match self.free.pop() {
            Some(token) => token,
            None => {
                let token = self.next_token;
                let Some(next) = token.checked_add(1) else {
                    self.db.connection_closed();
                    let _ = stream.shutdown(Shutdown::Both);
                    return false;
                };
                self.next_token = next;
                token
            }
        };
        self.poll
            .set_interest(stream.as_raw_fd(), token, true, false);

        let entry = self.db.clients().register(
            peer.clone(),
            local.clone(),
            stream.as_raw_fd(),
            self.poll.waker(),
            self.db.now_ms(),
        );
        let id = entry.id;
        let mut ctx = ConnCtx::new(id, peer, local);
        ctx.fd = stream.as_raw_fd();
        // The origin follows this connection's writes into the replication
        // stream, so the client can learn where its own write ended.
        ctx.origin = Some(Arc::new(crate::wait::WriteOrigin::new(self.db.waits())));
        if self.clients.len() <= token as usize {
            self.clients.resize_with(token as usize + 1, || None);
        }
        self.clients[token as usize] = Some(Client {
            stream,
            conn: Conn::new(&self.net),
            ctx,
            want_write: false,
            want_read: true,
            replica: None,
            replica_id: 0,
            entry: Some(entry),
        });
        self.open_clients += 1;
        true
    }
}
