//! TCP keepalive on the daemon's and the client's sockets, so a peer that vanished (a
//! reboot, a pulled cable, Wi-Fi gone) is noticed in about two minutes (about ten on a
//! macOS older than 10.8, which ignores the probe timings) instead of never.
//!
//! The protocol has long silent stretches: the daemon applying a big edit sends nothing, and
//! a server thread waiting for the next request reads nothing. An application timeout
//! cannot tell that silence from a dead peer; TCP keepalive can, because a live peer's
//! kernel answers the probes whatever its program is doing. A dead peer's blocked read then
//! fails, the connection ends, and what it held (handles, a PUT's or a writer's claim) is
//! released (RMT-006, RMT-007).
//!
//! The options are set with the platform's own `setsockopt` (libc on Unix, ws2_32 on
//! Windows) rather than a socket crate, so the vintage, PowerPC and Solaris builds need no
//! new dependency. Each option is best effort: a system without one keeps the others.

use std::net::TcpStream;

/// Quiet time before the first probe.
pub const IDLE_SECS: u32 = 60;
/// Time between unanswered probes.
pub const INTERVAL_SECS: u32 = 10;
/// Unanswered probes before the connection is dropped.
pub const PROBES: u32 = 6;

/// Turn keepalive on for `stream` with the timings above; failures are ignored.
pub fn enable(stream: &TcpStream) {
    imp::enable(stream);
}

#[cfg(unix)]
mod imp {
    use super::{IDLE_SECS, INTERVAL_SECS, PROBES};
    use std::os::unix::io::AsRawFd;

    fn set(fd: libc::c_int, level: libc::c_int, name: libc::c_int, value: libc::c_int) {
        // SAFETY: a plain int option on a socket this process owns.
        unsafe {
            libc::setsockopt(
                fd,
                level,
                name,
                (&value as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }

    pub fn enable(stream: &std::net::TcpStream) {
        let fd = stream.as_raw_fd();
        set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
        let (idle, interval, probes) = (IDLE_SECS as i32, INTERVAL_SECS as i32, PROBES as i32);
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, idle);
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, interval);
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, probes);
            // Probes pause while data is unacked; this bounds that case too (~15 min otherwise).
            set(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_USER_TIMEOUT,
                (idle + interval * probes) * 1000,
            );
        }
        #[cfg(target_os = "macos")]
        {
            // TCP_KEEPALIVE is the idle time on Darwin; the other two arrived in 10.8.
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPALIVE, idle);
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, interval);
            set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, probes);
        }
        #[cfg(any(target_os = "solaris", target_os = "illumos"))]
        {
            // Solaris takes the idle time and the give-up time, both in milliseconds.
            set(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_KEEPALIVE_THRESHOLD,
                idle * 1000,
            );
            let abort = (interval * probes) * 1000;
            set(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_KEEPALIVE_ABORT_THRESHOLD,
                abort,
            );
        }
        let _ = (idle, interval, probes);
    }
}

#[cfg(windows)]
mod imp {
    use super::{IDLE_SECS, INTERVAL_SECS, PROBES};
    use std::os::windows::io::AsRawSocket;

    const SOL_SOCKET: i32 = 0xffff;
    const SO_KEEPALIVE: i32 = 0x0008;
    const IPPROTO_TCP: i32 = 6;
    // Windows 10 1709 and later; an older Windows refuses them and keeps its own timings.
    const TCP_KEEPIDLE: i32 = 3;
    const TCP_KEEPINTVL: i32 = 17;
    const TCP_KEEPCNT: i32 = 16;
    /// `_WSAIOW(IOC_VENDOR, 4)`: idle and interval in ms, on every Windows since 2000.
    const SIO_KEEPALIVE_VALS: u32 = 0x9800_0004;

    #[repr(C)]
    struct TcpKeepalive {
        onoff: u32,
        keepalivetime: u32,
        keepaliveinterval: u32,
    }

    #[link(name = "ws2_32")]
    extern "system" {
        fn setsockopt(s: usize, level: i32, optname: i32, optval: *const u8, optlen: i32) -> i32;
        #[allow(clippy::too_many_arguments)]
        fn WSAIoctl(
            s: usize,
            code: u32,
            inbuf: *const u8,
            inlen: u32,
            outbuf: *mut u8,
            outlen: u32,
            returned: *mut u32,
            overlapped: *mut u8,
            completion: *const u8,
        ) -> i32;
    }

    fn set(socket: usize, level: i32, name: i32, value: u32) {
        // SAFETY: a plain DWORD option on a socket this process owns.
        unsafe {
            setsockopt(socket, level, name, (&value as *const u32).cast(), 4);
        }
    }

    pub fn enable(stream: &std::net::TcpStream) {
        let s = stream.as_raw_socket() as usize;
        set(s, SOL_SOCKET, SO_KEEPALIVE, 1);
        // The old interface first, so Windows 7 (the vintage build) gets the timings too.
        let vals = TcpKeepalive {
            onoff: 1,
            keepalivetime: IDLE_SECS * 1000,
            keepaliveinterval: INTERVAL_SECS * 1000,
        };
        let mut returned = 0u32;
        // SAFETY: the documented in-buffer for SIO_KEEPALIVE_VALS, no out-buffer, not overlapped.
        unsafe {
            WSAIoctl(
                s,
                SIO_KEEPALIVE_VALS,
                (&vals as *const TcpKeepalive).cast(),
                std::mem::size_of::<TcpKeepalive>() as u32,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
                std::ptr::null(),
            );
        }
        set(s, IPPROTO_TCP, TCP_KEEPIDLE, IDLE_SECS);
        set(s, IPPROTO_TCP, TCP_KEEPINTVL, INTERVAL_SECS);
        set(s, IPPROTO_TCP, TCP_KEEPCNT, PROBES);
    }
}

#[cfg(not(any(unix, windows)))]
mod imp {
    pub fn enable(_stream: &std::net::TcpStream) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The option is on after `enable`, read back from the kernel.
    #[cfg(unix)]
    #[test]
    fn keepalive_is_on_after_enable() {
        use std::os::unix::io::AsRawFd;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        enable(&client);
        let mut on: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: reading an int option into a local of its size.
        let rc = unsafe {
            libc::getsockopt(
                client.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_KEEPALIVE,
                (&mut on as *mut libc::c_int).cast(),
                &mut len,
            )
        };
        assert_eq!(rc, 0);
        assert_ne!(on, 0);
    }
}
