use std::borrow::Cow;
use std::io::{Error, ErrorKind, Result};

use httparse::Status;
use log::info;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs},
};

const MAX_HEADERS: usize = 128;
const MAX_HEADER_BYTES: usize = 64 * 1024;
const READ_CHUNK_SIZE: usize = 2048;

pub async fn connect<A: ToSocketAddrs>(addr: A, host: &str) -> Result<TcpStream> {
    let mut proxy = TcpStream::connect(addr).await?;
    let req = format!("CONNECT {} HTTP/1.1\r\nHost: {}\r\n\r\n", host, host);
    proxy.write_all(req.as_bytes()).await?;

    let mut buf = Vec::with_capacity(READ_CHUNK_SIZE);

    loop {
        read_header_chunk(
            &mut proxy,
            &mut buf,
            ErrorKind::ConnectionReset,
            "proxy closed",
            "proxy response too large",
        )
        .await?;

        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut resp = httparse::Response::new(&mut headers);

        match resp.parse(&buf) {
            Ok(Status::Complete(offset)) => {
                let code = resp.code.unwrap_or_default();
                if (200..300).contains(&code) && buf.len() == offset {
                    return Ok(proxy);
                }

                let error = format!("proxy response code {}", code);
                return Err(Error::other(error));
            }
            Ok(Status::Partial) => {
                info!("parse HTTP response partial, len: {}", buf.len());
            }
            Err(err) => {
                return Err(Error::other(format!("connect proxy error: {err}")));
            }
        }
    }
}

pub async fn accept(mut stream: TcpStream) -> Result<Incoming> {
    let mut buf = Vec::with_capacity(READ_CHUNK_SIZE);

    loop {
        read_header_chunk(
            &mut stream,
            &mut buf,
            ErrorKind::ConnectionAborted,
            "client closed",
            "http header too large",
        )
        .await?;

        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut req = httparse::Request::new(&mut headers);

        let header_len = match req.parse(&buf) {
            Ok(Status::Complete(offset)) => offset,
            Ok(Status::Partial) => continue,
            Err(err) => {
                return Err(Error::other(format!("http error: {err}")));
            }
        };

        let method = req
            .method
            .ok_or_else(|| Error::other("http method empty"))?;

        if method.eq_ignore_ascii_case("CONNECT") {
            let host = req
                .path
                .filter(|p| !p.is_empty())
                .ok_or_else(|| Error::other("CONNECT path empty"))?
                .to_string();
            let leftover = (header_len < buf.len()).then(|| buf[header_len..].to_vec());
            return Ok(Incoming::new_connect(stream, host, leftover));
        }

        let path = req
            .path
            .filter(|p| !p.is_empty())
            .ok_or_else(|| Error::other("http path empty"))?;

        let (authority, target) = parse_request_target(path)?;
        let host_value = match authority {
            Some(authority) => authority,
            None => find_host_header(req.headers).ok_or_else(|| Error::other("Host empty"))?,
        };
        let host = ensure_port(host_value, 80);
        let rewritten = rewrite_request(&req, &target, authority, &buf[header_len..]);
        return Ok(Incoming::new_http(stream, host, rewritten));
    }
}

pub struct Incoming {
    stream: TcpStream,
    host: String,
    request: Option<Vec<u8>>,
    is_connect: bool,
}

impl Incoming {
    fn new_connect(stream: TcpStream, host: String, leftover: Option<Vec<u8>>) -> Self {
        Self {
            stream,
            host,
            request: leftover,
            is_connect: true,
        }
    }

    fn new_http(stream: TcpStream, host: String, request: Vec<u8>) -> Self {
        Self {
            stream,
            host,
            request: Some(request),
            is_connect: false,
        }
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub async fn response_200(mut self) -> Result<(TcpStream, Option<Vec<u8>>)> {
        if self.is_connect {
            const HTTP_200_OK: &str = "HTTP/1.1 200 OK\r\n\r\n";
            self.stream.write_all(HTTP_200_OK.as_bytes()).await?;
        }

        Ok((self.stream, self.request))
    }

    /// Reject the request with an HTTP `status` and a plain-text `body`, then
    /// close the connection. A refused request needs an answer, otherwise the
    /// client sees only a dropped connection.
    pub async fn response(mut self, status: u16, body: &str) -> Result<()> {
        let response = format!(
            "HTTP/1.1 {status} {}\r\nContent-Type: text/plain; charset=utf-8\r\n\
            Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            reason(status),
            body.len()
        );
        self.stream.write_all(response.as_bytes()).await
    }

    pub async fn response_404(self) -> Result<()> {
        self.response(404, "").await
    }
}

async fn read_header_chunk(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    eof_kind: ErrorKind,
    eof_msg: &str,
    too_large_msg: &str,
) -> Result<()> {
    if buf.len() >= MAX_HEADER_BYTES {
        return Err(Error::other(too_large_msg));
    }

    let prev_len = buf.len();
    let target_len = if prev_len == buf.capacity() {
        (prev_len + READ_CHUNK_SIZE).min(MAX_HEADER_BYTES)
    } else {
        buf.capacity().min(MAX_HEADER_BYTES)
    };
    buf.resize(target_len, 0);

    let size = stream.read(&mut buf[prev_len..]).await?;
    if size == 0 {
        return Err(Error::new(eof_kind, eof_msg));
    }
    buf.truncate(prev_len + size);
    Ok(())
}

/// Split an HTTP request-target into an optional authority (for absolute-form
/// proxy requests like `http://host:port/path`) and the origin-form target to
/// forward to the origin server.
fn parse_request_target(path: &str) -> Result<(Option<&str>, Cow<'_, str>)> {
    if path.starts_with('/') || path == "*" {
        return Ok((None, Cow::Borrowed(path)));
    }

    let Some((scheme, rest)) = path.split_once("://") else {
        return Err(Error::other("invalid request target"));
    };
    if !scheme.eq_ignore_ascii_case("http") {
        return Err(Error::other("unsupported scheme"));
    }

    let rest = rest.split('#').next().unwrap_or(rest);
    let split_at = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..split_at];
    let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if authority.is_empty() {
        return Err(Error::other("Host empty"));
    }

    let tail = &rest[split_at..];
    let target = if tail.is_empty() {
        Cow::Borrowed("/")
    } else if tail.starts_with('?') {
        Cow::Owned(format!("/{tail}"))
    } else {
        Cow::Borrowed(tail)
    };

    Ok((Some(authority), target))
}

fn find_host_header<'a>(headers: &[httparse::Header<'a>]) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("host"))
        .and_then(|h| std::str::from_utf8(h.value).ok())
        .map(str::trim)
        .filter(|h| !h.is_empty())
}

fn ensure_port(host: &str, default_port: u16) -> String {
    let has_port = if let Some(rest) = host.strip_prefix('[') {
        rest.contains("]:")
    } else {
        host.contains(':')
    };

    if has_port {
        host.to_string()
    } else {
        format!("{host}:{default_port}")
    }
}

fn rewrite_request(
    req: &httparse::Request<'_, '_>,
    target: &str,
    authority: Option<&str>,
    body: &[u8],
) -> Vec<u8> {
    let method = req.method.unwrap_or_default();
    let version = req.version.unwrap_or(1);

    let connection_tokens: Vec<&str> = req
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("connection"))
        .filter_map(|h| std::str::from_utf8(h.value).ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .collect();

    let is_upgrade = req
        .headers
        .iter()
        .any(|h| h.name.eq_ignore_ascii_case("upgrade"))
        && connection_tokens
            .iter()
            .any(|t| t.eq_ignore_ascii_case("upgrade"));

    let mut out = Vec::with_capacity(body.len() + 256);
    out.extend_from_slice(method.as_bytes());
    out.push(b' ');
    out.extend_from_slice(target.as_bytes());
    out.extend_from_slice(b" HTTP/1.");
    out.push(b'0' + version);
    out.extend_from_slice(b"\r\n");

    if let Some(host) = authority {
        out.extend_from_slice(b"Host: ");
        out.extend_from_slice(host.as_bytes());
        out.extend_from_slice(b"\r\n");
    }

    for header in req.headers.iter() {
        if authority.is_some() && header.name.eq_ignore_ascii_case("host") {
            continue;
        }
        if is_proxy_header(header.name) {
            continue;
        }
        if !is_upgrade && is_hop_by_hop(header.name, &connection_tokens) {
            continue;
        }

        out.extend_from_slice(header.name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(header.value);
        out.extend_from_slice(b"\r\n");
    }

    if !is_upgrade {
        // Because `accept` hands off a raw TCP stream after the first request,
        // tell the origin server to close the connection so clients do not
        // reuse this proxy socket for subsequent requests.
        out.extend_from_slice(b"Connection: close\r\n");
    }

    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    out
}

fn is_proxy_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("proxy-connection")
        || name.eq_ignore_ascii_case("proxy-authorization")
        || name.eq_ignore_ascii_case("proxy-authenticate")
}

fn is_hop_by_hop(name: &str, connection_tokens: &[&str]) -> bool {
    if name.eq_ignore_ascii_case("connection")
        || name.eq_ignore_ascii_case("keep-alive")
        || name.eq_ignore_ascii_case("te")
    {
        return true;
    }

    // Never drop framing or target headers because the body stream is relayed
    // verbatim without re-encoding.
    if name.eq_ignore_ascii_case("host")
        || name.eq_ignore_ascii_case("content-length")
        || name.eq_ignore_ascii_case("transfer-encoding")
        || name.eq_ignore_ascii_case("trailer")
    {
        return false;
    }

    connection_tokens
        .iter()
        .any(|token| name.eq_ignore_ascii_case(token))
}

/// The reason phrase for the status codes a proxy sends on its own (RFC 9110
/// section 15). Any other code still gets a well-formed status line.
fn reason(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        407 => "Proxy Authentication Required",
        502 => "Bad Gateway",
        504 => "Gateway Timeout",
        _ => "Error",
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, (server, _)) =
            tokio::try_join!(TcpStream::connect(addr), listener.accept()).unwrap();
        (client, server)
    }

    #[test]
    fn parse_target_variants() {
        assert_eq!(
            parse_request_target("http://10.0.0.36:8000/v1/chat/completions").unwrap(),
            (
                Some("10.0.0.36:8000"),
                Cow::Borrowed("/v1/chat/completions")
            )
        );
        assert_eq!(
            parse_request_target("http://example.com").unwrap(),
            (Some("example.com"), Cow::Borrowed("/"))
        );
        assert_eq!(
            parse_request_target("http://example.com?stream=true").unwrap(),
            (Some("example.com"), Cow::Owned("/?stream=true".to_string()))
        );
        assert_eq!(
            parse_request_target("HTTP://[::1]:8000/v1/models").unwrap(),
            (Some("[::1]:8000"), Cow::Borrowed("/v1/models"))
        );
        assert_eq!(
            parse_request_target("http://user:pass@10.0.0.36:8000/v1/models#frag").unwrap(),
            (Some("10.0.0.36:8000"), Cow::Borrowed("/v1/models"))
        );
        assert_eq!(
            parse_request_target("/proxy?url=https://example.com").unwrap(),
            (None, Cow::Borrowed("/proxy?url=https://example.com"))
        );
        assert_eq!(
            parse_request_target("*").unwrap(),
            (None, Cow::Borrowed("*"))
        );
        assert!(parse_request_target("https://10.0.0.36:8000/v1/chat/completions").is_err());
        assert!(parse_request_target("http:///v1/chat/completions").is_err());
        assert!(parse_request_target("not-a-target").is_err());
    }

    #[test]
    fn ensure_port_variants() {
        assert_eq!(ensure_port("10.0.0.36:8000", 80), "10.0.0.36:8000");
        assert_eq!(ensure_port("10.0.0.36", 80), "10.0.0.36:80");
        assert_eq!(ensure_port("[::1]", 80), "[::1]:80");
        assert_eq!(ensure_port("[::1]:8000", 80), "[::1]:8000");
    }

    #[tokio::test]
    async fn accept_rewrites_absolute_post_with_many_headers_and_body() {
        let (mut client, server) = tcp_pair().await;

        let body = r#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#;
        let mut raw = format!(
            "POST http://10.0.0.36:8000/v1/chat/completions HTTP/1.1\r\n\
             Host: 10.0.0.36:8000\r\n\
             Proxy-Connection: keep-alive\r\n\
             Proxy-Authorization: Basic dXNlcjpwYXNz\r\n\
             Connection: keep-alive, X-Hop-Only\r\n\
             X-Hop-Only: secret\r\n\
             Keep-Alive: timeout=5\r\n\
             Authorization: Bearer sk-test\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n",
            body.len()
        );
        // Push total header count well past the old 16-header limit.
        for i in 0..20 {
            raw.push_str(&format!("X-Custom-{i}: value-{i}\r\n"));
        }
        raw.push_str("\r\n");
        raw.push_str(body);

        client.write_all(raw.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();

        let incoming = accept(server).await.unwrap();
        assert_eq!(incoming.host(), "10.0.0.36:8000");

        let (mut stream, req) = incoming.response_200().await.unwrap();
        let mut full = req.unwrap();
        stream.read_to_end(&mut full).await.unwrap();
        let req = String::from_utf8(full).unwrap();

        assert!(req.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(req.contains("\r\nHost: 10.0.0.36:8000\r\n"));
        assert!(req.contains("\r\nAuthorization: Bearer sk-test\r\n"));
        assert!(req.contains("\r\nX-Custom-19: value-19\r\n"));
        assert!(req.contains("\r\nConnection: close\r\n"));
        assert!(!req.contains("Proxy-Connection"));
        assert!(!req.contains("Proxy-Authorization"));
        assert!(!req.contains("X-Hop-Only"));
        assert!(!req.contains("Keep-Alive"));
        assert!(req.ends_with(&format!("\r\n\r\n{body}")));
    }

    #[tokio::test]
    async fn accept_handles_large_fragmented_headers() {
        let (mut client, server) = tcp_pair().await;

        let token = "a".repeat(3000);
        let raw = format!(
            "POST http://10.0.0.36:8000/v1/chat/completions HTTP/1.1\r\n\
             Host: 10.0.0.36:8000\r\n\
             Authorization: Bearer {token}\r\n\
             Content-Length: 2\r\n\
             \r\n\
             {{}}"
        );

        let writer = tokio::spawn(async move {
            for chunk in raw.as_bytes().chunks(500) {
                client.write_all(chunk).await.unwrap();
            }
            client.shutdown().await.unwrap();
        });

        let incoming = accept(server).await.unwrap();
        writer.await.unwrap();

        assert_eq!(incoming.host(), "10.0.0.36:8000");
        let (mut stream, req) = incoming.response_200().await.unwrap();
        let mut full = req.unwrap();
        stream.read_to_end(&mut full).await.unwrap();
        let req = String::from_utf8(full).unwrap();
        assert!(req.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(req.contains(&format!("Authorization: Bearer {token}\r\n")));
        assert!(req.ends_with("\r\n\r\n{}"));
    }

    #[tokio::test]
    async fn accept_extracts_host_from_uri_without_host_header_and_handles_ipv6() {
        let (mut client, server) = tcp_pair().await;
        client
            .write_all(b"GET http://[::1]/v1/models HTTP/1.0\r\n\r\n")
            .await
            .unwrap();

        let incoming = accept(server).await.unwrap();
        assert_eq!(incoming.host(), "[::1]:80");

        let (_stream, req) = incoming.response_200().await.unwrap();
        let req = String::from_utf8(req.unwrap()).unwrap();
        assert_eq!(
            req,
            "GET /v1/models HTTP/1.0\r\nHost: [::1]\r\nConnection: close\r\n\r\n"
        );
    }

    #[tokio::test]
    async fn accept_handles_origin_form_and_requires_host() {
        let (mut client, server) = tcp_pair().await;
        client
            .write_all(
                b"POST /v1/chat/completions HTTP/1.1\r\n\
                  Host: 10.0.0.36:8000\r\n\
                  Content-Length: 0\r\n\
                  \r\n",
            )
            .await
            .unwrap();

        let incoming = accept(server).await.unwrap();
        assert_eq!(incoming.host(), "10.0.0.36:8000");

        let (_stream, req) = incoming.response_200().await.unwrap();
        let req = String::from_utf8(req.unwrap()).unwrap();
        assert_eq!(
            req,
            "POST /v1/chat/completions HTTP/1.1\r\n\
             Host: 10.0.0.36:8000\r\n\
             Content-Length: 0\r\n\
             Connection: close\r\n\
             \r\n"
        );

        let (mut client, server) = tcp_pair().await;
        client
            .write_all(b"GET /v1/models HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let err = accept(server).await.err().unwrap();
        assert!(err.to_string().contains("Host empty"));
    }

    #[tokio::test]
    async fn accept_preserves_chunked_encoding_and_websocket_upgrade() {
        let (mut client, server) = tcp_pair().await;
        client
            .write_all(
                b"POST http://10.0.0.36:8000/v1/chat/completions HTTP/1.1\r\n\
                  Host: 10.0.0.36:8000\r\n\
                  Connection: keep-alive, Transfer-Encoding\r\n\
                  Transfer-Encoding: chunked\r\n\
                  \r\n\
                  0\r\n\r\n",
            )
            .await
            .unwrap();
        client.shutdown().await.unwrap();

        let incoming = accept(server).await.unwrap();
        let (mut stream, req) = incoming.response_200().await.unwrap();
        let mut full = req.unwrap();
        stream.read_to_end(&mut full).await.unwrap();
        let req = String::from_utf8(full).unwrap();
        assert!(req.contains("\r\nTransfer-Encoding: chunked\r\n"));
        assert!(req.contains("\r\nConnection: close\r\n"));
        assert!(req.ends_with("\r\n\r\n0\r\n\r\n"));

        let (mut client, server) = tcp_pair().await;
        client
            .write_all(
                b"GET http://10.0.0.36:8000/ws HTTP/1.1\r\n\
                  Host: 10.0.0.36:8000\r\n\
                  Proxy-Connection: keep-alive\r\n\
                  Connection: Upgrade\r\n\
                  Upgrade: websocket\r\n\
                  \r\n",
            )
            .await
            .unwrap();

        let incoming = accept(server).await.unwrap();
        let (_stream, req) = incoming.response_200().await.unwrap();
        let req = String::from_utf8(req.unwrap()).unwrap();
        assert!(req.starts_with("GET /ws HTTP/1.1\r\n"));
        assert!(req.contains("\r\nConnection: Upgrade\r\n"));
        assert!(req.contains("\r\nUpgrade: websocket\r\n"));
        assert!(!req.contains("Proxy-Connection"));
        assert!(!req.contains("Connection: close"));
    }

    #[tokio::test]
    async fn accept_connect_sends_200_and_keeps_pipelined_data() {
        let (mut client, server) = tcp_pair().await;
        client
            .write_all(b"CONNECT 10.0.0.36:8000 HTTP/1.1\r\nHost: 10.0.0.36:8000\r\n\r\n")
            .await
            .unwrap();

        let incoming = accept(server).await.unwrap();
        assert_eq!(incoming.host(), "10.0.0.36:8000");

        let (_stream, req) = incoming.response_200().await.unwrap();
        assert!(req.is_none());

        let mut resp = [0u8; 19];
        client.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp, b"HTTP/1.1 200 OK\r\n\r\n");

        let (mut client, server) = tcp_pair().await;
        client
            .write_all(b"CONNECT 10.0.0.36:8000 HTTP/1.1\r\nHost: 10.0.0.36:8000\r\n\r\nhello")
            .await
            .unwrap();
        client.shutdown().await.unwrap();

        let incoming = accept(server).await.unwrap();
        let (mut stream, leftover) = incoming.response_200().await.unwrap();

        let mut resp = [0u8; 19];
        client.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp, b"HTTP/1.1 200 OK\r\n\r\n");

        let mut data = leftover.unwrap_or_default();
        stream.read_to_end(&mut data).await.unwrap();
        assert_eq!(&data, b"hello");
    }

    #[tokio::test]
    async fn accept_rejects_oversized_headers() {
        let (mut client, server) = tcp_pair().await;
        let big = format!(
            "GET http://10.0.0.36:8000/ HTTP/1.1\r\nHost: 10.0.0.36:8000\r\nX-Big: {}\r\n\r\n",
            "x".repeat(MAX_HEADER_BYTES)
        );
        let writer = tokio::spawn(async move {
            let _ = client.write_all(big.as_bytes()).await;
        });

        let err = accept(server).await.err().unwrap();
        assert!(err.to_string().contains("too large"));
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn connect_accepts_many_proxy_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 256];
            let _ = stream.read(&mut req).await.unwrap();

            let mut resp = String::from("HTTP/1.1 200 Connection Established\r\n");
            for i in 0..20 {
                resp.push_str(&format!("X-Proxy-{i}: v{i}\r\n"));
            }
            resp.push_str("\r\n");
            stream.write_all(resp.as_bytes()).await.unwrap();
        });

        let _stream = connect(addr, "10.0.0.36:8000").await.unwrap();
        server.await.unwrap();
    }
}
