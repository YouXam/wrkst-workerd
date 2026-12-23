//! `--socket-fd`: listen sockets inherited from the parent process, named by descriptor on the
//! command line; and `--control-fd`, the descriptor the server writes its events to.
//!
//! This process keeps the inherited listen descriptor itself, exactly as it arrived (no
//! close-on-exec, so a `--watch` re-exec passes it on under the same number), and gives the server
//! a duplicate to own. This is the one place a number from the command line becomes an owned
//! descriptor.

#![allow(
    unsafe_code,
    reason = "the platform module turns a descriptor number into an owned handle"
)]

use std::fmt;
use std::io;

#[derive(Debug)]
pub enum Error {
    #[cfg_attr(
        windows,
        expect(dead_code, reason = "winsock reports a closed handle as not a socket")
    )]
    NotOpen,
    NotSocket,
    NotListening,
    /// `--admin-fd`'s descriptor: not a connected `AF_UNIX` `SOCK_STREAM`.
    NotConnectedUnixStream,
    /// `--cluster-listen-fd`'s descriptor: not a listening IPv4 or IPv6 socket.
    NotInet,
    /// `--admin-fd` where the platform has no `AF_UNIX` streams to hand over.
    #[cfg_attr(
        unix,
        expect(dead_code, reason = "only the Windows module answers this")
    )]
    Unsupported,
    Os(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotOpen => f.write_str("File descriptor is not open."),
            Self::NotSocket => f.write_str("File descriptor is not a socket."),
            Self::NotListening => f.write_str("Socket is not listening."),
            Self::NotConnectedUnixStream => {
                f.write_str("Admin value must be a connected Unix stream socket.")
            }
            Self::NotInet => f.write_str("Socket must be a listening IPv4 or IPv6 socket."),
            Self::Unsupported => f.write_str(
                "Admin value must be a connected Unix stream socket, which this platform cannot \
                 hand over.",
            ),
            Self::Os(error) => write!(f, "{error}"),
        }
    }
}

#[cfg_attr(unix, path = "socket_fd/unix.rs")]
#[cfg_attr(windows, path = "socket_fd/windows.rs")]
mod imp;

pub use imp::InheritedSocket;
pub use imp::admin_stream;
pub use imp::cluster_listener;
pub use imp::control_file;
