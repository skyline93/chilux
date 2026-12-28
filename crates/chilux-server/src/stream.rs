//! The transport of an accepted connection.
//!
//! A connection arrives over TCP or over a Unix domain socket. The two are
//! kept apart in one enum so the event loops do not have to care which one
//! they are talking to, while the operations that only exist for one of them
//! stay explicit.

use std::fs;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsRawFd, RawFd};
use std::path::Path;

/// One accepted connection.
pub enum Stream {
    /// A TCP connection.
    Tcp(mio::net::TcpStream),
    /// A Unix domain socket connection.
    Unix(mio::net::UnixStream),
}

impl Stream {
    /// The file descriptor behind the connection.
    pub fn as_raw_fd(&self) -> RawFd {
        match self {
            Self::Tcp(stream) => stream.as_raw_fd(),
            Self::Unix(stream) => stream.as_raw_fd(),
        }
    }

    /// Shut the connection down in both directions.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.shutdown(how),
            Self::Unix(stream) => stream.shutdown(how),
        }
    }

    /// Disable Nagle's algorithm; a Unix socket has no such option.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.set_nodelay(nodelay),
            Self::Unix(_) => Ok(()),
        }
    }

    /// The address of the peer.
    ///
    /// A Unix socket has no address, so it is reported the way Redis reports
    /// it: `unix:<path>`.
    pub fn peer(&self) -> String {
        match self {
            Self::Tcp(stream) => stream
                .peer_addr()
                .map(|addr| addr.to_string())
                .unwrap_or_default(),
            Self::Unix(_) => "unix".to_owned(),
        }
    }

    /// The local address of the connection.
    pub fn local(&self) -> String {
        match self {
            Self::Tcp(stream) => stream
                .local_addr()
                .map(|addr| addr.to_string())
                .unwrap_or_default(),
            Self::Unix(stream) => stream
                .local_addr()
                .ok()
                .and_then(|addr| addr.as_pathname().map(|path| path.display().to_string()))
                .unwrap_or_default(),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.read(buf),
            Self::Unix(stream) => stream.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.write(buf),
            Self::Unix(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush(),
            Self::Unix(stream) => stream.flush(),
        }
    }
}

/// Bind a Unix domain socket.
///
/// A socket file that is still there belongs to a running server, unless the
/// connection is refused: then it is stale and is replaced.
///
/// `mode` is the permission of the socket. `0` uses the umask of the process,
/// the way Redis does it.
pub fn bind_unix(path: &Path, mode: u32) -> io::Result<mio::net::UnixListener> {
    let listener = bind_unix_std(path, mode)?;
    Ok(mio::net::UnixListener::from_std(listener))
}

/// Bind a Unix domain socket with the standard library.
pub fn bind_unix_std(path: &Path, mode: u32) -> io::Result<std::os::unix::net::UnixListener> {
    if path.exists() {
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{} is already served by another process", path.display()),
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::ConnectionRefused => {
                // A socket left behind by a crashed server.
                fs::remove_file(path)?;
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!("cannot use {}: {err}", path.display()),
                ));
            }
        }
    }
    let listener = std::os::unix::net::UnixListener::bind(path)?;
    // The acceptor must never block in `accept`.
    listener.set_nonblocking(true)?;
    let permissions: u32 = if mode == 0 {
        // Read the umask without changing it, then apply it the way Redis does.
        let old = unsafe { libc::umask(0) };
        unsafe { libc::umask(old) };
        // `mode_t` is u32 on Linux and u16 on macOS; `u32::from` is only
        // "useless" on one of them.
        #[allow(clippy::useless_conversion)]
        {
            0o777u32 & !u32::from(old)
        }
    } else {
        mode
    };
    fs::set_permissions(path, fs::Permissions::from_mode(permissions))?;
    Ok(listener)
}

/// Remove a Unix domain socket.
pub fn unlink_unix(path: &Path) {
    let _ = fs::remove_file(path);
}

/// A listening socket.
pub enum Listener {
    /// A TCP listener.
    Tcp(mio::net::TcpListener),
    /// A Unix domain socket listener, with the path it was bound to.
    Unix(mio::net::UnixListener, String),
}

impl Listener {
    /// The file descriptor behind the listener.
    pub fn as_raw_fd(&self) -> RawFd {
        match self {
            Self::Tcp(listener) => listener.as_raw_fd(),
            Self::Unix(listener, _) => listener.as_raw_fd(),
        }
    }

    /// Accept one connection.
    pub fn accept(&self) -> io::Result<(Stream, String)> {
        match self {
            Self::Tcp(listener) => {
                let (stream, peer) = listener.accept()?;
                let peer = peer.to_string();
                Ok((Stream::Tcp(stream), peer))
            }
            Self::Unix(listener, path) => {
                let (stream, _) = listener.accept()?;
                // Redis reports the path of the socket as the peer address.
                Ok((Stream::Unix(stream), path.clone()))
            }
        }
    }
}
