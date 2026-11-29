//! The egress proxy: the secret it demands, what it admits, what it refuses,
//! and the tunnel it carries.

mod support;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use omnia_sandbox::{Child, Grant, Options};
use support::{Proxy, connect, proxy_of};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

// The proxy of a session around a private directory, admitting `hosts`,
// with the process that keeps it serving.
async fn proxy(hosts: &[&str]) -> (Proxy, Child) {
    let sandbox = connect(Options::default()).await;
    let grant = Grant {
        egress: hosts.iter().map(ToString::to_string).collect(),
        ..Grant::default()
    };
    proxy_of(&support::granted(&sandbox, None, &grant).await).await
}

// What the proxy answered one request with.
struct Answer {
    status: u16,
    // The status line and the headers.
    head: String,
    body: String,
    // The tunnel, after a `200`.
    stream: TcpStream,
}

async fn request(proxy: SocketAddr, request: &str) -> Answer {
    let mut stream = TcpStream::connect(proxy).await.expect("the proxy listens");
    stream.write_all(request.as_bytes()).await.expect("the request is written");
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let byte = stream.read_u8().await.expect("a response head");
        head.push(byte);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("a status line, not {head:?}"));
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.expect("the body");
    Answer {
        status,
        head,
        body: String::from_utf8_lossy(&body).into_owned(),
        stream,
    }
}

// A `CONNECT` presenting the session's own secret.
async fn connect_to(proxy: &Proxy, target: &str) -> Answer {
    connect_as(proxy.address, Some(&proxy.authorization()), target).await
}

// A `CONNECT` presenting `authorization`, or no credential at all.
async fn connect_as(proxy: SocketAddr, authorization: Option<&str>, target: &str) -> Answer {
    let authorization =
        authorization.map_or_else(String::new, |value| format!("Proxy-Authorization: {value}\r\n"));
    request(proxy, &format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n{authorization}\r\n"))
        .await
}

// An echo server on the host's loopback, answering one connection.
async fn echo_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("an echo server");
    let address = listener.local_addr().expect("its address");
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("a connection");
        let mut heard = [0; 4];
        stream.read_exact(&mut heard).await.expect("four bytes");
        stream.write_all(&heard).await.expect("echoed");
    });
    address
}

// A server on the host's loopback that accepts and then holds each
// connection open, saying nothing.
async fn silent_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a silent server");
    let address = listener.local_addr().expect("its address");
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.expect("a connection");
            tokio::spawn(async move {
                let _held = stream;
                std::future::pending::<()>().await;
            });
        }
    });
    address
}

fn ip(text: &str) -> IpAddr {
    text.parse().expect("an address")
}

// An address of the host's own beyond the special ranges, where it has one:
// the one a connected datagram socket is bound to, which sends nothing.
fn own_address() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("93.184.215.14:80").ok()?;
    let address = socket.local_addr().ok()?.ip();
    (!address.is_loopback() && !address.is_unspecified()).then_some(address)
}

// --- The proxy ---

// The secret is checked before the list, so neither no secret nor another
// session's opens a tunnel, even to a host on the list.
#[tokio::test]
async fn credential() {
    let server = echo_server().await;
    let target = format!("127.0.0.1:{}", server.port());
    let (other, _other_child) = proxy(&["127.0.0.1"]).await;
    let (proxy, _child) = proxy(&["127.0.0.1"]).await;
    let others = Proxy {
        secret: other.secret,
        ..proxy.clone()
    };

    for (authorization, whose) in
        [(None, "no secret"), (Some(others.authorization()), "another session's secret")]
    {
        let Answer {
            status, head, body, ..
        } = connect_as(proxy.address, authorization.as_deref(), &target).await;
        assert_eq!(status, 407, "{whose}: {body}");
        let challenge = head.lines().find_map(|line| line.strip_prefix("proxy-authenticate: "));
        assert!(challenge.is_some_and(|scheme| scheme.starts_with("Basic")), "{whose}: {head}");
    }

    let Answer {
        status,
        stream: mut tunnel,
        ..
    } = connect_to(&proxy, &target).await;
    assert_eq!(status, 200);
    tunnel.write_all(b"ping").await.expect("bytes into the tunnel");
    let mut echoed = [0; 4];
    tunnel.read_exact(&mut echoed).await.expect("bytes back");
    assert_eq!(&echoed, b"ping");
}

#[tokio::test]
async fn unlisted_host() {
    let (proxy, _child) = proxy(&["127.0.0.1", "registry.example.test"]).await;
    let Answer { status, body, .. } = connect_to(&proxy, "example.com:443").await;
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("not on the allowlist"), "{body}");

    // a listed name is admitted whether or not it resolves: an unreachable one is a 502
    let Answer { status, .. } = connect_to(&proxy, "registry.example.test:443").await;
    assert_eq!(status, 502);
}

#[tokio::test]
async fn suffix_pattern() {
    let (proxy, _child) = proxy(&["*.example.test"]).await;
    for target in ["example.test:443", "a.example.test:443", "b.a.example.test:443"] {
        let Answer { status, body, .. } = connect_to(&proxy, target).await;
        assert_eq!(status, 502, "{target} is admitted: {body}");
    }
    for target in ["notexample.test:443", "example.test.evil:443", "test:443"] {
        let Answer { status, body, .. } = connect_to(&proxy, target).await;
        assert_eq!(status, 403, "{target} is refused: {body}");
    }
}

#[tokio::test]
async fn loopback_resolution() {
    let server = echo_server().await;
    let (proxy, _child) = proxy(&["localhost"]).await;
    let Answer { status, body, .. } =
        connect_to(&proxy, &format!("localhost:{}", server.port())).await;
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("loopback"), "{body}");
}

#[tokio::test]
async fn loopback_literal() {
    let server = echo_server().await;
    let (proxy, _child) = proxy(&["127.0.0.1"]).await;
    let Answer {
        status,
        stream: mut tunnel,
        ..
    } = connect_to(&proxy, &format!("127.0.0.1:{}", server.port())).await;
    assert_eq!(status, 200);

    tunnel.write_all(b"ping").await.expect("bytes into the tunnel");
    let mut echoed = [0; 4];
    tunnel.read_exact(&mut echoed).await.expect("bytes back");
    assert_eq!(&echoed, b"ping");
}

// The proxy is one session's. Once the session's process is gone, a tunnel
// it carried is closed with it rather than left to drain on its own.
#[tokio::test]
async fn session_drop() {
    let server = silent_server().await;
    let (proxy, child) = proxy(&["127.0.0.1"]).await;
    let Answer {
        status,
        stream: mut tunnel,
        ..
    } = connect_to(&proxy, &format!("127.0.0.1:{}", server.port())).await;
    assert_eq!(status, 200);

    drop(child);

    let mut byte = [0; 1];
    let closed = tokio::time::timeout(Duration::from_secs(5), tunnel.read(&mut byte)).await;
    assert!(matches!(closed, Ok(Ok(0) | Err(_))), "the tunnel stayed open: {closed:?}");
    let refused =
        tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(proxy.address)).await;
    assert!(matches!(refused, Ok(Err(_))), "the proxy still listens: {refused:?}");
}

#[tokio::test]
async fn denied_literals() {
    let mut rows = vec![
        ("169.254.169.254".to_owned(), "a cloud metadata address"),
        ("fd00:ec2::254".to_owned(), "a cloud metadata address"),
        ("::ffff:100.100.100.200".to_owned(), "a cloud metadata address"),
        ("fe80::1".to_owned(), "a link-local address"),
        ("224.0.0.1".to_owned(), "a multicast address"),
        ("255.255.255.255".to_owned(), "the broadcast address"),
        ("0.0.0.0".to_owned(), "an unspecified address"),
    ];
    rows.extend(own_address().map(|address| (address.to_string(), "an address of the host's own")));
    let listed: Vec<&str> = rows.iter().map(|(address, _)| address.as_str()).collect();
    let (proxy, _child) = proxy(&listed).await;
    for (address, class) in &rows {
        let target = match ip(address) {
            IpAddr::V4(_) => format!("{address}:80"),
            IpAddr::V6(_) => format!("[{address}]:80"),
        };
        let Answer { status, body, .. } = connect_to(&proxy, &target).await;
        assert_eq!(status, 403, "{target}: {body}");
        assert!(body.contains(class), "{target}: {body}");
    }
}

#[tokio::test]
async fn plain_http() {
    let (proxy, _child) = proxy(&["127.0.0.1", "example.com"]).await;
    let authorization = proxy.authorization();
    let get = format!(
        "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\nProxy-Authorization: \
         {authorization}\r\n\r\n"
    );
    let Answer { status, body, .. } = request(proxy.address, &get).await;
    assert_eq!(status, 405, "{body}");

    let portless =
        format!("CONNECT example.com HTTP/1.1\r\nProxy-Authorization: {authorization}\r\n\r\n");
    let Answer { status, body, .. } = request(proxy.address, &portless).await;
    assert_eq!(status, 400, "{body}");
}

// Every proxy variable carries the same URL, the secret included.
#[tokio::test]
async fn environment() {
    let sandbox = connect(Options::default()).await;
    let output = support::run(&support::session(&sandbox, None).await, "env").await;
    let env = String::from_utf8_lossy(&output.stdout).into_owned();
    let url = env
        .lines()
        .find_map(|line| line.strip_prefix("HTTPS_PROXY="))
        .unwrap_or_else(|| panic!("HTTPS_PROXY is set: {env}"));
    let proxy = Proxy::parse(url);
    assert_eq!(proxy.address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST), "a loopback proxy: {url}");
    assert!(!proxy.secret.is_empty(), "a secret: {url}");
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"]
    {
        assert!(env.contains(&format!("{name}={url}\n")), "{name}: {env}");
    }
    for name in ["NO_PROXY", "no_proxy"] {
        assert!(env.contains(&format!("{name}=127.0.0.1,localhost,::1,[::1]\n")), "{name}: {env}");
    }
}

// --- Inside the session ---

// With the kernel closing the network to loopback, the proxy is the one way
// out. Nothing resolves inside, a direct connect fails, and a tunnel to a
// listed host carries bytes. On Linux, loopback is 127.0.0.1 and ::1 alone,
// however a v4 address is spelled. A server there is held without
// accepting, since the kernel completes the handshake on its own.
#[tokio::test]
async fn confined_egress() {
    let workspace = tempfile::tempdir().expect("a workspace");
    let tree = workspace.path().join("tree");
    std::fs::create_dir_all(&tree).expect("the tree");
    support::probe(&tree);
    let server = echo_server().await;
    let sandbox = connect(Options::default()).await;
    let grant = Grant {
        egress: vec!["127.0.0.1".to_owned()],
        ..Grant::default()
    };
    let bound = Duration::from_secs(20);

    let control = support::probe_outside(&tree, &["resolve", "localhost"]);
    assert!(control.status.success(), "the resolver answers outside");

    let session = support::granted(&sandbox, Some(&tree), &grant).await;
    let output = support::sh(&session, "./probe resolve example.com")
        .output(bound)
        .await
        .expect("the probe answers");
    assert!(!output.status.success(), "a name resolved inside: {output:?}");

    let session = support::granted(&sandbox, Some(&tree), &grant).await;
    let script = "env -u HTTPS_PROXY -u https_proxy -u HTTP_PROXY -u http_proxy -u ALL_PROXY \
                  -u all_proxy curl -sS --max-time 10 https://example.com";
    let output = support::sh(&session, script).output(bound).await.expect("curl answers");
    assert!(!output.status.success(), "a direct connect reached out: {output:?}");

    let session = support::granted(&sandbox, Some(&tree), &grant).await;
    let output = support::sh(&session, &format!("./probe tunnel 127.0.0.1:{}", server.port()))
        .output(bound)
        .await
        .expect("the probe answers");
    assert!(output.status.success(), "the tunnel: {}", String::from_utf8_lossy(&output.stderr));

    // a direct connect by address, on Linux
    #[cfg(target_os = "linux")]
    {
        let held = |address: SocketAddr| {
            let listener = std::net::TcpListener::bind(address)
                .unwrap_or_else(|error| panic!("a server on {address}: {error}"));
            let port = listener.local_addr().expect("its address").port();
            (listener, port)
        };
        let (_v4, v4) = held(SocketAddr::new(ip("127.0.0.1"), 0));
        let (_v6, v6) = held(SocketAddr::new(ip("::1"), 0));
        let (_beside, beside) = held(SocketAddr::new(ip("127.0.0.2"), 0));
        let own = own_address().map(|address| (address, held(SocketAddr::new(address, 0))));
        let inside = async |address: &str| {
            let session = support::granted(&sandbox, Some(&tree), &grant).await;
            support::sh(&session, &format!("./probe connect '{address}'"))
                .output(bound)
                .await
                .expect("the probe answers")
        };

        let mut local = vec![format!("127.0.0.2:{beside}"), format!("[::ffff:127.0.0.2]:{beside}")];
        local.extend(
            own.iter().map(|(address, (_, port))| SocketAddr::new(*address, *port).to_string()),
        );
        for address in &local {
            let control = support::probe_outside(&tree, &["connect", address.as_str()]);
            assert!(
                control.status.success(),
                "{address} outside: {}",
                support::text(&control.stderr)
            );
        }
        let documentation = ["192.0.2.1:80", "[2001:db8::1]:80"].map(str::to_owned);
        for address in documentation.iter().chain(&local) {
            let output = inside(address).await;
            let stderr = support::text(&output.stderr);
            assert!(!output.status.success(), "{address} was reached inside");
            assert!(stderr.contains("EACCES"), "{address}: {stderr}");
        }

        for address in
            [format!("127.0.0.1:{v4}"), format!("[::ffff:127.0.0.1]:{v4}"), format!("[::1]:{v6}")]
        {
            let output = inside(&address).await;
            assert!(output.status.success(), "{address}: {}", support::text(&output.stderr));
        }
    }
}

// Loopback is every session's, so one session reaches another's proxy. It
// can neither present that proxy's secret nor read it from the other
// session's process, so a host on the other's list stays shut to it.
#[cfg(target_os = "macos")]
#[tokio::test]
async fn neighbour_proxy() {
    let workspace = tempfile::tempdir().expect("a workspace");
    let tree = workspace.path().join("tree");
    std::fs::create_dir_all(&tree).expect("the tree");
    support::probe(&tree);
    let server = echo_server().await;
    let sandbox = connect(Options::default()).await;
    let listing = Grant {
        egress: vec!["127.0.0.1".to_owned()],
        ..Grant::default()
    };
    let (neighbour, child) = proxy_of(&support::granted(&sandbox, None, &listing).await).await;
    let pid = child.pid().to_string();
    let bound = Duration::from_secs(20);

    let control = support::probe_outside(&tree, &["procargs", &pid]);
    assert!(control.status.success(), "the sysctl answers outside every session");

    let session = support::granted(&sandbox, Some(&tree), &Grant::default()).await;
    let script = format!(
        "HTTPS_PROXY=http://{} ./probe tunnel 127.0.0.1:{}",
        neighbour.address,
        server.port()
    );
    let output = support::sh(&session, &script).output(bound).await.expect("the probe answers");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "a tunnel opened through the neighbour's proxy");
    assert!(stderr.contains(" 407 "), "{stderr}");

    let session = support::granted(&sandbox, Some(&tree), &Grant::default()).await;
    let output = support::sh(&session, &format!("./probe procargs {pid}"))
        .output(bound)
        .await
        .expect("the probe answers");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "the neighbour's arguments and environment were read");
    assert!(stderr.contains("sysctl"), "{stderr}");
}
