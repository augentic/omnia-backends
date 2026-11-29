//! The host's half of a session's TCP: a seccomp filter pauses each
//! `connect` a session's process makes and hands it to the host.
//!
//! The host makes a connect to `127.0.0.1` or `::1` itself, on the caller's
//! own socket, and hands any other back to the kernel, where Landlock
//! refuses TCP. It connects the address it copied, so the caller cannot
//! change the address once it is checked. `::ffff:127.0.0.1` is loopback
//! too, since the kernel connects it as `127.0.0.1`.

use std::io;
use std::mem::offset_of;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tracing::{Instrument as _, Span};

// The filter hands its listener to the host. Once the host holds a connect,
// only a fatal signal ends the caller's wait, since a restarted connect
// would find its socket already connecting.
const FLAGS: libc::c_ulong =
    libc::SECCOMP_FILTER_FLAG_NEW_LISTENER | libc::SECCOMP_FILTER_FLAG_WAIT_KILLABLE_RECV;

// `connect` in the host's own ABI goes to the listener, and this filter
// allows every other call. A connect it lets through meets Landlock, which
// admits no TCP at all.
static CONNECT: [libc::sock_filter; 6] = [
    load(ARCH_OFFSET),
    unless(AUDIT_ARCH, 3),
    load(NR_OFFSET),
    unless(SYS_CONNECT, 1),
    give(libc::SECCOMP_RET_USER_NOTIF),
    give(libc::SECCOMP_RET_ALLOW),
];

// Where `struct seccomp_data` holds the call's number and its ABI.
const NR_OFFSET: u32 = 0;
const ARCH_OFFSET: u32 = 4;

// The host's `AUDIT_ARCH_*`, which libc leaves out. No seccomp filter
// compiles on any other machine.
const AUDIT_ARCH: u32 = cfg_select! {
    target_arch = "x86_64" => 0xc000_003e,
    target_arch = "aarch64" => 0xc000_00b7,
    _ => 0,
};

#[expect(clippy::cast_possible_truncation, reason = "a syscall number is small")]
const SYS_CONNECT: u32 = libc::SYS_connect as u32;

#[expect(clippy::cast_possible_truncation, reason = "the flag is bit 0")]
const CONTINUE: u32 = libc::SECCOMP_USER_NOTIF_FLAG_CONTINUE as u32;

#[expect(clippy::cast_possible_truncation, reason = "a descriptor is four bytes")]
const FD_SIZE: libc::c_uint = size_of::<RawFd>() as libc::c_uint;

// The shortest `sockaddr_in6` the kernel connects, one with no scope id.
const SIN6_LEN_RFC2133: usize = 24;

const fn load(offset: u32) -> libc::sock_filter {
    instruction(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, offset)
}

// Falls through on `value`, and skips `count` instructions on anything else.
const fn unless(value: u32, count: u8) -> libc::sock_filter {
    instruction(libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K, count, value)
}

const fn give(action: u32) -> libc::sock_filter {
    instruction(libc::BPF_RET | libc::BPF_K, 0, action)
}

#[expect(clippy::cast_possible_truncation, reason = "a classic BPF opcode is 16 bits")]
const fn instruction(code: u32, jf: u8, k: u32) -> libc::sock_filter {
    libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    }
}

// The child's end of the socket pair its listener crosses to the host, held
// by the command's `pre_exec` hook.
pub struct Handoff(OwnedFd);

impl Handoff {
    // Starts the host's supervisor on the runtime building the command. It
    // waits for the listener, and ends without one when the command is
    // dropped unspawned.
    pub fn start() -> Result<Self> {
        let runtime = tokio::runtime::Handle::try_current()
            .context("a session's command is built on a tokio runtime")?;
        let (host, child) = UnixStream::pair().context("pairing a session's supervisor")?;
        runtime.spawn(supervise(host).instrument(Span::current()));
        Ok(Self(child.into()))
    }

    // Installs the connect filter, the process's last, and sends its
    // listener to the host. It runs in the child between fork and exec, so
    // it allocates only on its failure path.
    #[expect(unsafe_code, reason = "`seccomp` has no safe wrapper")]
    pub fn listen(&self) -> io::Result<()> {
        let program = libc::sock_fprog {
            len: u16::try_from(CONNECT.len()).map_err(io::Error::other)?,
            filter: CONNECT.as_ptr().cast_mut(),
        };
        let mode = libc::c_ulong::from(libc::SECCOMP_SET_MODE_FILTER);
        // SAFETY: the kernel copies the program, a static, and reads nothing
        // else.
        let listener = unsafe { libc::syscall(libc::SYS_seccomp, mode, FLAGS, &raw const program) };
        send(self.0.as_fd(), opened(listener)?.as_fd())
    }
}

// The descriptor a syscall opened, or the error it set.
#[expect(unsafe_code, reason = "the descriptor is the syscall's to hand over")]
fn opened(returned: libc::c_long) -> io::Result<OwnedFd> {
    if returned < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = RawFd::try_from(returned).map_err(io::Error::other)?;
    // SAFETY: the kernel opened `fd` for this process, and nothing else owns
    // it.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

// One byte over `socket`, carrying `listener`.
#[expect(unsafe_code, reason = "a descriptor crosses a socket through raw `sendmsg` alone")]
fn send(socket: BorrowedFd<'_>, listener: BorrowedFd<'_>) -> io::Result<()> {
    let mut byte = [0u8];
    let mut payload = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: byte.len(),
    };
    let mut control = Control::default();
    let mut message = message(&mut payload, &mut control)?;
    // SAFETY: the control buffer holds a header and one descriptor, which
    // `message` sized it for, and `CMSG_FIRSTHDR` returns its start.
    unsafe {
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(FD_SIZE).try_into().map_err(io::Error::other)?;
        libc::CMSG_DATA(header).cast::<RawFd>().write_unaligned(listener.as_raw_fd());
    }
    // SAFETY: the message points at live buffers of the lengths it gives.
    let sent = unsafe { libc::sendmsg(socket.as_raw_fd(), &raw mut message, libc::MSG_NOSIGNAL) };
    if sent < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

// Room for one control message carrying one descriptor, aligned as its
// header must be.
type Control = [u64; 4];

// A message of `payload` with room for one descriptor in `control`.
#[expect(unsafe_code, reason = "`msghdr` has private padding on some libcs")]
fn message(payload: &mut libc::iovec, control: &mut Control) -> io::Result<libc::msghdr> {
    // SAFETY: an all-zero `msghdr` is an empty message.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = payload;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    // SAFETY: `CMSG_SPACE` is arithmetic.
    let space = unsafe { libc::CMSG_SPACE(FD_SIZE) };
    message.msg_controllen = space.try_into().map_err(io::Error::other)?;
    Ok(message)
}

// The listener the child sends, then its connects until every process it
// filters is gone. A supervisor that stops leaves the session's connects
// failing, since a closed listener answers each one `ENOSYS`.
async fn supervise(host: UnixStream) {
    let served = match receive(host).await {
        Ok(Some(listener)) => serve(listener).await,
        Ok(None) => Ok(()),
        Err(error) => Err(error),
    };
    if let Err(error) = served {
        tracing::warn!(%error, "a session's connect supervisor stopped");
    }
}

// `None` once the child's end closed with no listener: its command failed
// first, or never spawned.
async fn receive(host: UnixStream) -> io::Result<Option<OwnedFd>> {
    host.set_nonblocking(true)?;
    let host = tokio::net::UnixStream::from_std(host)?;
    loop {
        host.readable().await?;
        match host.try_io(Interest::READABLE, || take_listener(host.as_fd())) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            received => return received,
        }
    }
}

#[expect(unsafe_code, reason = "a descriptor crosses a socket through raw `recvmsg` alone")]
fn take_listener(host: BorrowedFd<'_>) -> io::Result<Option<OwnedFd>> {
    let mut byte = [0u8];
    let mut payload = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: byte.len(),
    };
    let mut control = Control::default();
    let mut message = message(&mut payload, &mut control)?;
    let flags = libc::MSG_CMSG_CLOEXEC | libc::MSG_DONTWAIT;
    // SAFETY: the message points at live buffers of the lengths it gives.
    let read = unsafe { libc::recvmsg(host.as_raw_fd(), &raw mut message, flags) };
    if read < 0 {
        return Err(io::Error::last_os_error());
    }
    if read == 0 {
        return Ok(None);
    }
    // SAFETY: the kernel wrote the control buffer, and a header
    // `CMSG_FIRSTHDR` returns lies within it, its descriptor after it.
    unsafe {
        let header = libc::CMSG_FIRSTHDR(&raw const message);
        if header.is_null()
            || (*header).cmsg_level != libc::SOL_SOCKET
            || (*header).cmsg_type != libc::SCM_RIGHTS
        {
            return Err(io::Error::other("the child sent no listener"));
        }
        let fd = libc::CMSG_DATA(header).cast::<RawFd>().read_unaligned();
        Ok(Some(OwnedFd::from_raw_fd(fd)))
    }
}

// Each connect is answered on a blocking thread of its own. The listener is
// held open until the last answer is sent, so its number names no other
// file meanwhile. `RECV` blocks whatever the descriptor's flags, so it is
// called only once `poll` reports a request.
#[expect(unsafe_code, reason = "tokio cannot check a descriptor it registers")]
async fn serve(listener: OwnedFd) -> io::Result<()> {
    let listener = Arc::new(listener);
    // SAFETY: the registration holds an `Arc` over the descriptor, which
    // stays open as the same file for as long.
    let readiness =
        unsafe { AsyncFd::register_with_interest(Arc::clone(&listener), Interest::READABLE) }?;
    loop {
        let mut ready = readiness.readable().await?;
        let events = events(listener.as_fd())?;
        if events & libc::POLLIN == 0 {
            if events & libc::POLLHUP != 0 {
                return Ok(());
            }
            ready.clear_ready();
            continue;
        }
        let request = match Request::receive(listener.as_fd()) {
            Ok(request) => request,
            Err(error) if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::EINTR)) => {
                continue;
            }
            Err(error) => return Err(error),
        };
        let listener = Arc::clone(&listener);
        let span = Span::current();
        tokio::task::spawn_blocking(move || span.in_scope(|| request.answer(listener.as_fd())));
    }
}

// What the listener has ready now, without waiting.
#[expect(unsafe_code, reason = "`poll` has no safe wrapper")]
fn events(listener: BorrowedFd<'_>) -> io::Result<libc::c_short> {
    let mut poll = libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        // SAFETY: one live `pollfd`, polled without waiting.
        if unsafe { libc::poll(&raw mut poll, 1, 0) } >= 0 {
            return Ok(poll.revents);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

// One paused connect, by the notification the kernel sent for it.
struct Request(libc::seccomp_notif);

impl Request {
    #[expect(unsafe_code, reason = "the listener's ioctls have no safe wrapper")]
    fn receive(listener: BorrowedFd<'_>) -> io::Result<Self> {
        let data = libc::seccomp_data {
            nr: 0,
            arch: 0,
            instruction_pointer: 0,
            args: [0; 6],
        };
        let mut notification = libc::seccomp_notif {
            id: 0,
            pid: 0,
            flags: 0,
            data,
        };
        // SAFETY: the kernel writes one `seccomp_notif`, which it demands be
        // zeroed first.
        let received = unsafe {
            libc::ioctl(listener.as_raw_fd(), libc::SECCOMP_IOCTL_NOTIF_RECV, &raw mut notification)
        };
        if received < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(notification))
    }

    // The connect made here when it asks for loopback, and resumed for the
    // kernel to answer otherwise. A caller already gone takes no answer.
    #[expect(unsafe_code, reason = "the listener's ioctls have no safe wrapper")]
    fn answer(&self, listener: BorrowedFd<'_>) {
        let (error, flags) = match self.loopback(listener) {
            Ok(Some(connected)) => {
                (connected.err().map_or(0, |error| -error.raw_os_error().unwrap_or(libc::EIO)), 0)
            }
            Ok(None) => (0, CONTINUE),
            Err(error) => {
                tracing::debug!(%error, "a session's connect left to the kernel");
                (0, CONTINUE)
            }
        };
        let response = libc::seccomp_notif_resp {
            id: self.0.id,
            val: 0,
            error,
            flags,
        };
        // SAFETY: the kernel reads one `seccomp_notif_resp`.
        let sent = unsafe {
            libc::ioctl(listener.as_raw_fd(), libc::SECCOMP_IOCTL_NOTIF_SEND, &raw const response)
        };
        if sent < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(libc::ENOENT) {
                tracing::warn!(%error, "a session's connect went unanswered");
            }
        }
    }

    // The caller's socket connected here, when the address it asked for is
    // loopback. `None` leaves the connect to the kernel.
    fn loopback(&self, listener: BorrowedFd<'_>) -> io::Result<Option<io::Result<()>>> {
        let [socket, address, length, ..] = self.0.data.args;
        let process = Process::of(self.0.pid)?;
        self.valid(listener)?;
        let Some(address) = Address::read(self.0.pid, address, length)? else {
            return Ok(None);
        };
        let socket = process.descriptor(socket)?;
        self.valid(listener)?;
        Ok(Some(address.connect(socket.as_fd())))
    }

    // The caller still waits on this request, so what was read of it was
    // read of the caller.
    #[expect(unsafe_code, reason = "the listener's ioctls have no safe wrapper")]
    fn valid(&self, listener: BorrowedFd<'_>) -> io::Result<()> {
        // SAFETY: the kernel reads one `u64`.
        let valid = unsafe {
            libc::ioctl(
                listener.as_raw_fd(),
                libc::SECCOMP_IOCTL_NOTIF_ID_VALID,
                &raw const self.0.id,
            )
        };
        if valid < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }
}

// The caller's process, by a pidfd over its thread group's leader, the one
// thread `pidfd_open` takes before Linux 6.9.
struct Process(OwnedFd);

impl Process {
    #[expect(unsafe_code, reason = "`pidfd_open` has no safe wrapper")]
    fn of(thread: u32) -> io::Result<Self> {
        let status = std::fs::read_to_string(format!("/proc/{thread}/status"))?;
        let leader: libc::pid_t = status
            .lines()
            .find_map(|line| line.strip_prefix("Tgid:"))
            .and_then(|leader| leader.trim().parse().ok())
            .ok_or_else(|| io::Error::other(format!("no thread group in /proc/{thread}/status")))?;
        // SAFETY: two integers in, a descriptor or -1 out.
        opened(unsafe { libc::syscall(libc::SYS_pidfd_open, leader, 0) }).map(Self)
    }

    // A copy of the caller's descriptor `fd`, sharing its open file.
    #[expect(unsafe_code, reason = "`pidfd_getfd` has no safe wrapper")]
    fn descriptor(&self, fd: u64) -> io::Result<OwnedFd> {
        let fd = RawFd::try_from(fd & 0xffff_ffff).map_err(io::Error::other)?;
        // SAFETY: three integers in, a descriptor or -1 out.
        opened(unsafe { libc::syscall(libc::SYS_pidfd_getfd, self.0.as_raw_fd(), fd, 0) })
    }
}

// The address a connect asked for, as the bytes it passed: at most a
// `sockaddr_in6`, which is all the kernel reads of an inet address.
struct Address {
    bytes: [u8; size_of::<libc::sockaddr_in6>()],
    length: usize,
}

impl Address {
    // `None` unless the address is loopback as passed, so the kernel answers
    // everything it would refuse.
    #[expect(unsafe_code, reason = "`process_vm_readv` has no safe wrapper")]
    fn read(thread: u32, pointer: u64, length: u64) -> io::Result<Option<Self>> {
        let asked = usize::try_from(length & 0xffff_ffff).map_err(io::Error::other)?;
        if asked > size_of::<libc::sockaddr_storage>() {
            return Ok(None);
        }
        let mut bytes = [0; size_of::<libc::sockaddr_in6>()];
        let length = asked.min(bytes.len());
        let local = libc::iovec {
            iov_base: bytes.as_mut_ptr().cast(),
            iov_len: length,
        };
        let remote = libc::iovec {
            iov_base: std::ptr::without_provenance_mut(
                usize::try_from(pointer).map_err(io::Error::other)?,
            ),
            iov_len: length,
        };
        let pid = libc::pid_t::try_from(thread).map_err(io::Error::other)?;
        // SAFETY: the local buffer holds `length` bytes, and the kernel
        // checks the remote range against the caller's memory.
        let read =
            unsafe { libc::process_vm_readv(pid, &raw const local, 1, &raw const remote, 1, 0) };
        if read < 0 {
            return Err(io::Error::last_os_error());
        }
        let address = Self { bytes, length };
        Ok((usize::try_from(read).ok() == Some(length) && address.is_loopback()).then_some(address))
    }

    fn is_loopback(&self) -> bool {
        let family = u16::from_ne_bytes([self.bytes[0], self.bytes[1]]);
        match libc::c_int::from(family) {
            libc::AF_INET if self.length >= size_of::<libc::sockaddr_in>() => {
                let at = offset_of!(libc::sockaddr_in, sin_addr);
                self.bytes[at..at + 4] == Ipv4Addr::LOCALHOST.octets()
            }
            libc::AF_INET6 if self.length >= SIN6_LEN_RFC2133 => {
                let at = offset_of!(libc::sockaddr_in6, sin6_addr);
                let mut octets = [0; 16];
                octets.copy_from_slice(&self.bytes[at..at + 16]);
                let address = Ipv6Addr::from(octets);
                address == Ipv6Addr::LOCALHOST
                    || address.to_ipv4_mapped() == Some(Ipv4Addr::LOCALHOST)
            }
            _ => false,
        }
    }

    #[expect(unsafe_code, reason = "`connect` over a borrowed socket has no safe wrapper")]
    fn connect(&self, socket: BorrowedFd<'_>) -> io::Result<()> {
        let length = libc::socklen_t::try_from(self.length).map_err(io::Error::other)?;
        // SAFETY: the kernel copies `length` bytes of a live buffer.
        if unsafe { libc::connect(socket.as_raw_fd(), self.bytes.as_ptr().cast(), length) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}
