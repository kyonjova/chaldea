//! Lightweight async HTTP/1.1 + SSE client talking to `chaldea uplink` over Tokio TCP.
//!
//! Uses only `tokio` and `serde_json` (no extra HTTP client crates) so `chaldea top` stays
//! small and self-contained.

use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use rustls_pki_types::ServerName;
use serde_json::Value;
use tokio::io::{
    AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf,
};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_rustls::client::TlsStream as ClientTlsStream;

use crate::prom::{format_host_header, parse_http_url};

const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HTTP_BODY_BYTES: u64 = 8 * 1024 * 1024;
const METRICS_SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const LOGS_SSE_IDLE_TIMEOUT: Duration = Duration::from_secs(45);

enum ClientStream {
    Plain(TcpStream),
    Tls(Box<ClientTlsStream<TcpStream>>),
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[derive(Clone)]
pub struct UplinkClient {
    host: String,
    port: u16,
    tls_connector: Option<tokio_rustls::TlsConnector>,
    api_key: String,
}

impl std::fmt::Debug for UplinkClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UplinkClient")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("use_tls", &self.tls_connector.is_some())
            .field("api_key", &"<redacted>")
            .finish()
    }
}

#[derive(Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub body: String,
}

#[derive(Debug)]
pub enum ClientEvent {
    History(Value),
    Live(Value),
    Cluster(Value),
    Groups(Value),
    Operation(Value),
    Benchmark(Value),
    Disconnected(String),
    LogLine { stream_id: u64, line: String },
    LogEnd { stream_id: u64 },
}

impl UplinkClient {
    #[cfg(test)]
    pub fn new(base_url: &str, api_key: String) -> Result<Self, String> {
        Self::new_with_ca(base_url, api_key, None)
    }

    pub fn new_with_ca(
        base_url: &str,
        api_key: String,
        ca_cert: Option<PathBuf>,
    ) -> Result<Self, String> {
        let api_key = api_key.trim().to_owned();
        if api_key.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
            return Err("invalid API key: must not contain CR/LF or NUL bytes".to_owned());
        }
        let trimmed = base_url.trim();
        let use_tls = trimmed.starts_with("https://");
        let (host, port) =
            parse_http_url(trimmed).ok_or_else(|| format!("invalid Uplink URL: {base_url}"))?;
        let tls_connector = if use_tls {
            Some(
                crate::tls::build_client_connector(ca_cert.as_deref())
                    .map_err(|e| e.to_string())?,
            )
        } else {
            None
        };
        Ok(Self {
            host,
            port,
            tls_connector,
            api_key,
        })
    }

    async fn connect(&self) -> Result<ClientStream, String> {
        let host_hdr = format_host_header(&self.host, self.port);
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| format!("cannot connect to {host_hdr}: {e}"))?;
        let Some(connector) = &self.tls_connector else {
            return Ok(ClientStream::Plain(tcp));
        };
        let server_name = ServerName::try_from(self.host.clone())
            .map_err(|_| format!("invalid TLS server name: {}", self.host))?;
        let tls = connector
            .connect(server_name, tcp)
            .await
            .map_err(|e| format!("TLS handshake failed with {host_hdr}: {e}"))?;
        Ok(ClientStream::Tls(Box::new(tls)))
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        json_body: Option<&str>,
    ) -> Result<HttpResponse, String> {
        tokio::time::timeout(HTTP_TIMEOUT, async {
            let mut stream = self.connect().await?;
            let host_hdr = format_host_header(&self.host, self.port);
            let body = json_body.unwrap_or("");
            let mut req = format!(
                "{method} {path} HTTP/1.1\r\nHost: {host_hdr}\r\nAuthorization: Bearer {}\r\nAccept: application/json\r\nConnection: close\r\n",
                self.api_key
            );
            if json_body.is_some() {
                req.push_str(&format!(
                    "Content-Type: application/json\r\nContent-Length: {}\r\n",
                    body.len()
                ));
            } else if matches!(method, "POST" | "PUT" | "PATCH") {
                req.push_str("Content-Length: 0\r\n");
            }
            req.push_str("\r\n");
            stream
                .write_all(req.as_bytes())
                .await
                .map_err(|e| format!("write error: {e}"))?;
            if !body.is_empty() {
                stream
                    .write_all(body.as_bytes())
                    .await
                    .map_err(|e| format!("write error: {e}"))?;
            }

            let mut raw = Vec::with_capacity(8192);
            stream
                .take(MAX_HTTP_BODY_BYTES)
                .read_to_end(&mut raw)
                .await
                .map_err(|e| format!("read error: {e}"))?;
            let split = raw
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .ok_or_else(|| "malformed HTTP response".to_owned())?;
            let header_str = std::str::from_utf8(&raw[..split])
                .map_err(|_| "invalid HTTP headers".to_owned())?;
            let status = header_str
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|c| c.parse::<u16>().ok())
                .ok_or_else(|| "missing HTTP status code".to_owned())?;
            let body_bytes = &raw[split + 4..];
            let is_chunked = header_str.lines().any(|l| {
                let lower = l.to_ascii_lowercase();
                lower.starts_with("transfer-encoding:") && lower.contains("chunked")
            });
            let body_str = if is_chunked {
                decode_chunked(body_bytes)
                    .and_then(|v| String::from_utf8(v).ok())
                    .ok_or_else(|| "invalid chunked response".to_owned())?
            } else {
                String::from_utf8_lossy(body_bytes).into_owned()
            };
            Ok(HttpResponse {
                status,
                body: body_str,
            })
        })
        .await
        .map_err(|_| format!("request to {path} timed out"))?
    }

    pub async fn get_json(&self, path: &str) -> Result<Value, String> {
        let resp = self.request("GET", path, None).await?;
        if resp.status == 401 {
            return Err("unauthorized: invalid or missing API key".to_owned());
        }
        if !(200..300).contains(&resp.status) {
            let msg = serde_json::from_str::<Value>(&resp.body)
                .ok()
                .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_owned))
                .unwrap_or_else(|| format!("HTTP {}", resp.status));
            return Err(msg);
        }
        serde_json::from_str(&resp.body).map_err(|e| format!("invalid JSON from {path}: {e}"))
    }

    /// Subscribe to `/api/metrics/stream`, forwarding `sample` events until disconnected.
    pub async fn stream_metrics(&self, tx: &mpsc::Sender<ClientEvent>) -> Result<(), String> {
        self.stream_sse(
            "/api/metrics/stream",
            METRICS_SSE_IDLE_TIMEOUT,
            |event, data| {
                let tx = tx.clone();
                async move {
                    if event == "sample"
                        && let Ok(val) = serde_json::from_str::<Value>(&data)
                    {
                        let _ = tx.try_send(ClientEvent::Live(val));
                    }
                    true
                }
            },
        )
        .await
    }

    /// Subscribe to `/api/groups/{group}/logs`, forwarding `line` and `end` events with async
    /// backpressure so large initial bursts never drop or terminate the stream.
    pub async fn stream_logs(
        &self,
        stream_id: u64,
        group: &str,
        launch: Option<&str>,
        tx: &mpsc::Sender<ClientEvent>,
    ) -> Result<(), String> {
        let path = match launch {
            Some(id) => format!("/api/groups/{group}/logs?launch={id}"),
            None => format!("/api/groups/{group}/logs"),
        };
        self.stream_sse(&path, LOGS_SSE_IDLE_TIMEOUT, |event, data| {
            let tx = tx.clone();
            async move {
                match event.as_str() {
                    "line" => tx
                        .send(ClientEvent::LogLine {
                            stream_id,
                            line: data,
                        })
                        .await
                        .is_ok(),
                    "end" => {
                        let _ = tx.send(ClientEvent::LogEnd { stream_id }).await;
                        false
                    }
                    _ => true,
                }
            }
        })
        .await
    }

    /// Subscribe to `/api/services/{id}/logs`, forwarding `line` and `end` events.
    pub async fn stream_service_logs(
        &self,
        stream_id: u64,
        service_id: &str,
        tx: &mpsc::Sender<ClientEvent>,
    ) -> Result<(), String> {
        let path = format!("/api/services/{service_id}/logs");
        self.stream_sse(&path, LOGS_SSE_IDLE_TIMEOUT, |event, data| {
            let tx = tx.clone();
            async move {
                match event.as_str() {
                    "line" => tx
                        .send(ClientEvent::LogLine {
                            stream_id,
                            line: data,
                        })
                        .await
                        .is_ok(),
                    "end" => {
                        let _ = tx.send(ClientEvent::LogEnd { stream_id }).await;
                        false
                    }
                    _ => true,
                }
            }
        })
        .await
    }

    async fn stream_sse<F, Fut>(
        &self,
        path: &str,
        idle_timeout: Duration,
        mut on_event: F,
    ) -> Result<(), String>
    where
        F: FnMut(String, String) -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let mut reader = tokio::time::timeout(HTTP_TIMEOUT, async {
            let mut stream = self.connect().await?;
            let host_hdr = format_host_header(&self.host, self.port);
            let req = format!(
                "GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nAuthorization: Bearer {}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n",
                self.api_key
            );
            stream
                .write_all(req.as_bytes())
                .await
                .map_err(|e| format!("write error: {e}"))?;

            let mut reader = BufReader::new(stream);
            let mut status_line = String::new();
            reader
                .read_line(&mut status_line)
                .await
                .map_err(|e| format!("read error: {e}"))?;
            let status = status_line
                .split_whitespace()
                .nth(1)
                .and_then(|c| c.parse::<u16>().ok())
                .unwrap_or(0);
            let mut chunked = false;
            loop {
                let mut hdr = String::new();
                let n = reader
                    .read_line(&mut hdr)
                    .await
                    .map_err(|e| format!("header error: {e}"))?;
                if n == 0 || hdr == "\r\n" || hdr == "\n" {
                    break;
                }
                let lower = hdr.to_ascii_lowercase();
                if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
                    chunked = true;
                }
            }
            if status == 401 {
                return Err("unauthorized: invalid or missing API key".to_owned());
            }
            if status != 200 {
                return Err(format!("stream returned HTTP {status}"));
            }
            Ok((reader, chunked))
        })
        .await
        .map_err(|_| "SSE connect/header timed out".to_owned())??;

        let chunked = reader.1;
        let reader = &mut reader.0;
        let mut event_name = String::new();
        let mut data_buf = String::new();
        let mut has_data = false;
        let mut raw_line_buf = Vec::with_capacity(512);
        let mut pending: Vec<u8> = Vec::new();

        loop {
            let chunk: Vec<u8> = tokio::time::timeout(idle_timeout, async {
                if chunked {
                    read_http_chunk(reader).await
                } else {
                    raw_line_buf.clear();
                    let n = reader
                        .read_until(b'\n', &mut raw_line_buf)
                        .await
                        .map_err(|e| format!("stream error: {e}"))?;
                    if n == 0 {
                        Ok(None)
                    } else {
                        Ok(Some(raw_line_buf.clone()))
                    }
                }
            })
            .await
            .map_err(|_| format!("stream idle timeout after {} s", idle_timeout.as_secs()))??
            .unwrap_or_default();

            if chunk.is_empty() {
                break;
            }
            pending.extend_from_slice(&chunk);
            while let Some(nl) = pending.iter().position(|&b| b == b'\n') {
                let mut line_bytes = pending.drain(..=nl).collect::<Vec<u8>>();
                if line_bytes.last() == Some(&b'\n') {
                    line_bytes.pop();
                }
                if line_bytes.last() == Some(&b'\r') {
                    line_bytes.pop();
                }
                let raw_line = String::from_utf8_lossy(&line_bytes);
                if raw_line.is_empty() {
                    if has_data {
                        let ev = if event_name.is_empty() {
                            "message".to_owned()
                        } else {
                            std::mem::take(&mut event_name)
                        };
                        let data = std::mem::take(&mut data_buf);
                        has_data = false;
                        if !on_event(ev, data).await {
                            return Ok(());
                        }
                    } else {
                        event_name.clear();
                    }
                } else if let Some(ev) = raw_line.strip_prefix("event:") {
                    event_name = ev.trim().to_owned();
                } else if let Some(d) = raw_line.strip_prefix("data:") {
                    if has_data {
                        data_buf.push('\n');
                    }
                    has_data = true;
                    data_buf.push_str(d.strip_prefix(' ').unwrap_or(d));
                }
            }
        }
        Ok(())
    }
}

async fn read_http_chunk(reader: &mut BufReader<ClientStream>) -> Result<Option<Vec<u8>>, String> {
    let mut size_line = String::new();
    let n = reader
        .read_line(&mut size_line)
        .await
        .map_err(|e| format!("chunk error: {e}"))?;
    if n == 0 {
        return Ok(None);
    }
    let hex = size_line.split(';').next().unwrap_or("").trim();
    let size = usize::from_str_radix(hex, 16).map_err(|_| format!("bad chunk size: {hex:?}"))?;
    if size == 0 {
        return Ok(None);
    }
    if size > 16 * 1024 * 1024 {
        return Err(format!("chunk too large ({size} bytes)"));
    }
    let mut buf = vec![0u8; size];
    reader
        .read_exact(&mut buf)
        .await
        .map_err(|e| format!("chunk read error: {e}"))?;
    let mut crlf = [0u8; 2];
    let _ = reader.read_exact(&mut crlf).await;
    Ok(Some(buf))
}

fn decode_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&data[..crlf])
            .ok()?
            .split(';')
            .next()?
            .trim();
        let size = usize::from_str_radix(size_str, 16).ok()?;
        data = &data[crlf + 2..];
        if size == 0 {
            break;
        }
        if data.len() < size {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uplink_client_trims_api_key_and_rejects_embedded_crlf() {
        let ok = UplinkClient::new("http://127.0.0.1:7575", "  secret-key\n".into()).unwrap();
        assert_eq!(ok.api_key, "secret-key");
        assert!(UplinkClient::new("http://127.0.0.1:7575", "bad\r\nX-Injected: 1".into()).is_err());
        assert!(UplinkClient::new("http://127.0.0.1:7575", "bad\nkey".into()).is_err());
    }
}
