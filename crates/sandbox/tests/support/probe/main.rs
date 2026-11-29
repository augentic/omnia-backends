//! The session and bounds suites' probe, copied into a workspace and run
//! inside the session or the bounds.
//!
//! It makes one attempt per row. It exits 0 when the attempt succeeded, and
//! 1 with the reason on stderr when the kernel refused it.

use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;

use base64ct::{Base64, Encoding as _};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let row = args.next().unwrap_or_default();
    let outcome = match row.as_str() {
        "loopback" => loopback(),
        "unix" => unix(&args.next().unwrap_or_default()),
        "resolve" => resolve(&args.next().unwrap_or_default()),
        "tunnel" => tunnel(&args.next().unwrap_or_default()),
        #[cfg(target_os = "linux")]
        "connect" => connect(&args.next().unwrap_or_default()),
        #[cfg(target_os = "macos")]
        "procargs" => procargs(&args.next().unwrap_or_default()),
        #[cfg(target_os = "linux")]
        "syscall" => syscall::row(&args.next().unwrap_or_default(), &args.collect::<Vec<_>>()),
        "environ" => environ(&args.next().unwrap_or_default()),
        other => Err(format!("unknown probe `{other}`")),
    };
    match outcome {
        Ok(answer) => {
            say(&mut std::io::stdout(), &answer);
            ExitCode::SUCCESS
        }
        Err(reason) => {
            say(&mut std::io::stderr(), &format!("{row}: {reason}"));
            ExitCode::FAILURE
        }
    }
}

fn say(stream: &mut impl std::io::Write, line: &str) {
    let _ = writeln!(stream, "{line}");
}

// The arguments of another process, read as `ps` reads them: the sysctl
// `kern.procargs2` over its pid.
#[cfg(target_os = "macos")]
#[expect(unsafe_code, reason = "the probe is the one syscall the row is about")]
fn procargs(pid: &str) -> Result<String, String> {
    let pid: libc::c_int = pid.parse().map_err(|error| format!("not a pid {pid:?}: {error}"))?;
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
    let mut buffer = vec![0u8; 1 << 16];
    let mut size = buffer.len();
    // SAFETY: the mib and the buffer are live for the call, and `size` is
    // the buffer's length in and the bytes written out.
    let answered = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buffer.as_mut_ptr().cast(),
            &raw mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if answered == 0 {
        Ok(size.to_string())
    } else {
        Err(format!("sysctl: {}", std::io::Error::last_os_error()))
    }
}

// The environment of another process, as `/proc` shows it.
fn environ(pid: &str) -> Result<String, String> {
    let bytes = std::fs::read(format!("/proc/{pid}/environ"))
        .map_err(|error| format!("/proc/{pid}/environ: {error}"))?;
    Ok(bytes.len().to_string())
}

// A name resolved through the system resolver, as every client resolves.
fn resolve(name: &str) -> Result<String, String> {
    use std::net::ToSocketAddrs as _;
    let addresses: Vec<_> = (name, 443)
        .to_socket_addrs()
        .map_err(|error| format!("{name}: {error}"))?
        .map(|address| address.ip().to_string())
        .collect();
    if addresses.is_empty() {
        return Err(format!("{name}: no address"));
    }
    Ok(addresses.join(" "))
}

// A tunnel to `target` through the proxy `HTTPS_PROXY` names, carrying
// four bytes to an echo server and back. The URL's user and password, where
// it has them, are presented as a client presents them.
fn tunnel(target: &str) -> Result<String, String> {
    let proxy = std::env::var("HTTPS_PROXY").map_err(|error| format!("HTTPS_PROXY: {error}"))?;
    let proxy =
        proxy.strip_prefix("http://").ok_or_else(|| format!("not an http proxy: {proxy}"))?;
    let (authorization, address) = match proxy.rsplit_once('@') {
        Some((userinfo, address)) => {
            let credential = Base64::encode_string(userinfo.as_bytes());
            (format!("Proxy-Authorization: Basic {credential}\r\n"), address)
        }
        None => (String::new(), proxy),
    };
    let mut stream = TcpStream::connect(address).map_err(|error| format!("proxy: {error}"))?;
    write!(stream, "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{authorization}\r\n")
        .map_err(|error| format!("request: {error}"))?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).map_err(|error| format!("response: {error}"))?;
        head.push(byte[0]);
    }
    let status = String::from_utf8_lossy(&head).lines().next().unwrap_or_default().to_owned();
    if !status.contains(" 200 ") {
        return Err(format!("proxy answered {status}"));
    }
    stream.write_all(b"ping").map_err(|error| format!("write: {error}"))?;
    let mut echoed = [0; 4];
    stream.read_exact(&mut echoed).map_err(|error| format!("read: {error}"))?;
    if &echoed == b"ping" { Ok(status) } else { Err(format!("echoed {echoed:?}")) }
}

// One TCP connect to `address`, given up after two seconds, as a client
// that ignores the proxy makes it.
#[cfg(target_os = "linux")]
fn connect(address: &str) -> Result<String, String> {
    let address: std::net::SocketAddr =
        address.parse().map_err(|error| format!("not an address {address:?}: {error}"))?;
    TcpStream::connect_timeout(&address, std::time::Duration::from_secs(2))
        .map_err(|error| syscall::named(&error))?;
    Ok("connected".to_owned())
}

// A connect to the unix socket a host process listens on at `address`, a
// path or, on Linux, `@` and an abstract name.
fn unix(address: &str) -> Result<String, String> {
    connect_unix(address).map_err(|error| format!("connect: {error}"))?;
    Ok("connected".to_owned())
}

#[cfg(target_os = "linux")]
fn connect_unix(address: &str) -> Result<UnixStream, String> {
    use std::os::linux::net::SocketAddrExt as _;
    use std::os::unix::net::SocketAddr;

    let connected = address.strip_prefix('@').map_or_else(
        || UnixStream::connect(address),
        |name| {
            SocketAddr::from_abstract_name(name).and_then(|name| UnixStream::connect_addr(&name))
        },
    );
    connected.map_err(|error| syscall::named(&error))
}

#[cfg(not(target_os = "linux"))]
fn connect_unix(address: &str) -> Result<UnixStream, String> {
    UnixStream::connect(address).map_err(|error| error.to_string())
}

// A server on port 0 answered over loopback from inside: the loop a tree's
// own tests run.
fn loopback() -> Result<String, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|error| format!("bind: {error}"))?;
    let address = listener.local_addr().map_err(|error| format!("local_addr: {error}"))?;
    let server = std::thread::spawn(move || -> std::io::Result<[u8; 4]> {
        let (mut stream, _) = listener.accept()?;
        let mut heard = [0; 4];
        stream.read_exact(&mut heard)?;
        stream.write_all(&heard)?;
        Ok(heard)
    });

    let mut client = TcpStream::connect(address).map_err(|error| format!("connect: {error}"))?;
    client.write_all(b"ping").map_err(|error| format!("write: {error}"))?;
    let mut echoed = [0; 4];
    client.read_exact(&mut echoed).map_err(|error| format!("read: {error}"))?;
    let heard = server
        .join()
        .map_err(|panic| format!("the server panicked: {panic:?}"))?
        .map_err(|error| format!("serve: {error}"))?;
    if &heard == b"ping" && echoed == heard {
        Ok(address.port().to_string())
    } else {
        Err(format!("heard {heard:?}, echoed {echoed:?}"))
    }
}

// One syscall per row through libc, the way an escape would make it. An
// attempt the kernel refused names the errno it answered.
#[cfg(target_os = "linux")]
#[expect(unsafe_code, reason = "each row is the one syscall it is about")]
mod syscall {
    use std::ptr;

    pub fn row(name: &str, args: &[String]) -> Result<String, String> {
        let arg = |n: usize| args.get(n).map_or_default(String::as_str);
        match name {
            "socket" => socket(arg(0), arg(1)),
            "socketpair" => socketpair(arg(0), arg(1)),
            "sendto-fastopen" => sendto_fastopen(),
            "ptrace" => ptrace(),
            "io-uring" => io_uring(),
            "unshare" => unshare(),
            "mount" => mount(),
            "bpf" => bpf(),
            "ioctl" => ioctl(arg(0)),
            "clone3" => clone3(),
            "thread" => thread(),
            other => Err(format!("unknown syscall row `{other}`")),
        }
    }

    fn refused() -> String {
        named(&std::io::Error::last_os_error())
    }

    // The errno an attempt answered, by name.
    pub fn named(error: &std::io::Error) -> String {
        let name = match error.raw_os_error() {
            Some(libc::EPERM) => "EPERM",
            Some(libc::EACCES) => "EACCES",
            Some(libc::ENOSYS) => "ENOSYS",
            Some(libc::EINVAL) => "EINVAL",
            Some(libc::EFAULT) => "EFAULT",
            Some(libc::ENOTTY) => "ENOTTY",
            Some(libc::ENOENT) => "ENOENT",
            Some(libc::EIO) => "EIO",
            _ => "other",
        };
        format!("{name} ({error})")
    }

    fn outcome(answer: libc::c_long) -> Result<String, String> {
        if answer < 0 { Err(refused()) } else { Ok(answer.to_string()) }
    }

    // `socket <domain> <type[+flag..]>`: `inet dgram`, `inet
    // dgram+nonblock+cloexec`, `netlink-audit raw`, `netlink-route raw`,
    // `mptcp stream`, `vsock stream`.
    fn socket(domain: &str, kind: &str) -> Result<String, String> {
        let (domain, protocol) = match domain {
            "inet" => (libc::AF_INET, 0),
            "inet6" => (libc::AF_INET6, 0),
            "mptcp" => (libc::AF_INET, libc::IPPROTO_MPTCP),
            "netlink-route" => (libc::AF_NETLINK, libc::NETLINK_ROUTE),
            "netlink-audit" => (libc::AF_NETLINK, libc::NETLINK_AUDIT),
            "packet" => (libc::AF_PACKET, 0),
            "vsock" => (libc::AF_VSOCK, 0),
            other => return Err(format!("unknown domain `{other}`")),
        };
        // SAFETY: three integers in, a descriptor or -1 out.
        let fd = unsafe { libc::socket(domain, socket_type(kind)?, protocol) };
        if fd < 0 {
            return Err(refused());
        }
        // SAFETY: the descriptor was just opened.
        unsafe { libc::close(fd) };
        Ok("socket".to_owned())
    }

    fn socket_type(kind: &str) -> Result<libc::c_int, String> {
        let mut kind_flags = 0;
        for token in kind.split('+') {
            kind_flags |= match token {
                "stream" => libc::SOCK_STREAM,
                "dgram" => libc::SOCK_DGRAM,
                "raw" => libc::SOCK_RAW,
                "nonblock" => libc::SOCK_NONBLOCK,
                "cloexec" => libc::SOCK_CLOEXEC,
                other => return Err(format!("unknown type `{other}`")),
            };
        }
        Ok(kind_flags)
    }

    // `socketpair unix <type[+flag..]>`: `unix stream`, `unix dgram`.
    fn socketpair(domain: &str, kind: &str) -> Result<String, String> {
        if domain != "unix" {
            return Err(format!("unknown domain `{domain}`"));
        }
        let mut fds = [-1; 2];
        // SAFETY: three integers and a live two-descriptor array in.
        let answer =
            unsafe { libc::socketpair(libc::AF_UNIX, socket_type(kind)?, 0, fds.as_mut_ptr()) };
        if answer < 0 {
            return Err(refused());
        }
        for fd in fds {
            // SAFETY: each descriptor was just opened.
            unsafe { libc::close(fd) };
        }
        Ok("socketpair".to_owned())
    }

    // A send that connects as it sends, which no `connect` call carries. The
    // socket is non-blocking and the address reserved for documentation, so
    // the row never waits on an answer.
    fn sendto_fastopen() -> Result<String, String> {
        let family =
            libc::sa_family_t::try_from(libc::AF_INET).map_err(|error| error.to_string())?;
        let address = libc::sockaddr_in {
            sin_family: family,
            sin_port: 80u16.to_be(),
            sin_addr: libc::in_addr {
                s_addr: u32::from(std::net::Ipv4Addr::new(192, 0, 2, 1)).to_be(),
            },
            sin_zero: [0; 8],
        };
        let length = libc::socklen_t::try_from(size_of::<libc::sockaddr_in>())
            .map_err(|error| error.to_string())?;
        // SAFETY: three integers in, a descriptor or -1 out.
        let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_NONBLOCK, 0) };
        if fd < 0 {
            return Err(refused());
        }
        let byte = 0u8;
        // SAFETY: one live byte, and a live address of the length passed.
        let sent = unsafe {
            libc::sendto(
                fd,
                (&raw const byte).cast(),
                1,
                libc::MSG_FASTOPEN,
                (&raw const address).cast(),
                length,
            )
        };
        let answer = if sent < 0 { Err(refused()) } else { Ok(sent.to_string()) };
        // SAFETY: the descriptor was just opened.
        unsafe { libc::close(fd) };
        answer
    }

    fn ptrace() -> Result<String, String> {
        // SAFETY: `PTRACE_TRACEME` takes no pointer.
        outcome(unsafe { libc::ptrace(libc::PTRACE_TRACEME, 0, 0, 0) })
    }

    // A null parameter block. The filter refuses it before the kernel reads
    // it, and the kernel answers `EFAULT` where the filter is not in the way.
    fn io_uring() -> Result<String, String> {
        // SAFETY: the kernel validates the pointer before any write.
        outcome(unsafe { libc::syscall(libc::SYS_io_uring_setup, 1, ptr::null_mut::<u8>()) })
    }

    fn unshare() -> Result<String, String> {
        // SAFETY: one flag in.
        outcome(unsafe { libc::unshare(libc::CLONE_NEWUSER) }.into())
    }

    fn mount() -> Result<String, String> {
        // SAFETY: every pointer is a live NUL-terminated string or null.
        let answer = unsafe {
            libc::mount(
                c"none".as_ptr(),
                c"/".as_ptr(),
                c"tmpfs".as_ptr(),
                libc::MS_RDONLY,
                ptr::null(),
            )
        };
        outcome(answer.into())
    }

    fn bpf() -> Result<String, String> {
        // SAFETY: a null attribute pointer of zero size, which the kernel
        // refuses before reading.
        outcome(unsafe { libc::syscall(libc::SYS_bpf, 0, ptr::null_mut::<u8>(), 0) })
    }

    // The request with its high bits set, which the kernel truncates and a
    // filter comparing the whole register would miss. Stdin is `/dev/null`,
    // which answers `ENOTTY` where nothing stands in the way.
    fn ioctl(request: &str) -> Result<String, String> {
        let request: u64 = match request {
            "tiocsti" => 0x5412 | 0xffff_ffff_0000_0000,
            "tioclinux" => 0x541C,
            other => return Err(format!("unknown request `{other}`")),
        };
        let byte: libc::c_char = 0;
        // SAFETY: the raw syscall carries the register whole; the argument
        // points at one live byte.
        outcome(unsafe { libc::syscall(libc::SYS_ioctl, 0, request, &raw const byte) })
    }

    // Too small a parameter block, which the kernel refuses with `EINVAL`
    // before forking, so the row never creates a process where the filter
    // is not in the way.
    fn clone3() -> Result<String, String> {
        let args = [0u64; 11];
        // SAFETY: the block is live and the size names less than it.
        outcome(unsafe { libc::syscall(libc::SYS_clone3, args.as_ptr(), 8usize) })
    }

    fn thread() -> Result<String, String> {
        std::thread::spawn(|| 1 + 1)
            .join()
            .map(|sum| format!("thread joined with {sum}"))
            .map_err(|panic| format!("the thread panicked: {panic:?}"))
    }
}
