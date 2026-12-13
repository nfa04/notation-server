//! `notation-server healthcheck`: asks the running server on this machine for `/api/health`,
//! for the container's HEALTHCHECK (the image has no curl).

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The address to ask for a `BIND` value: a wildcard address becomes the loopback one.
pub fn target_of(bind: &str) -> String {
    match bind.rsplit_once(':') {
        Some((host, port)) => {
            let host = match host.trim_matches(['[', ']']) {
                "" | "0.0.0.0" | "::" => "127.0.0.1",
                other if other.contains(':') => return format!("[{other}]:{port}"),
                other => other,
            };
            format!("{host}:{port}")
        }
        None => format!("127.0.0.1:{bind}"),
    }
}

/// Whether the start of an HTTP answer is a 200.
pub fn is_ok_status(head: &[u8]) -> bool {
    let text = String::from_utf8_lossy(head);
    let mut parts = text.lines().next().unwrap_or("").split_whitespace();
    parts.next().is_some_and(|v| v.starts_with("HTTP/")) && parts.next() == Some("200")
}

/// Asks `bind`'s server for `/api/health`; Ok when it answers 200 within a few seconds.
pub async fn probe(bind: &str) -> Result<(), String> {
    let target = target_of(bind);
    let work = async {
        let mut stream = tokio::net::TcpStream::connect(&target)
            .await
            .map_err(|e| format!("cannot connect to {target}: {e}"))?;
        let request =
            format!("GET /api/health HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n");
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        let mut head = vec![0_u8; 64];
        let n = stream.read(&mut head).await.map_err(|e| e.to_string())?;
        if is_ok_status(&head[..n]) {
            Ok(())
        } else {
            Err("the server answered something other than 200".to_owned())
        }
    };
    tokio::time::timeout(Duration::from_secs(4), work)
        .await
        .map_err(|_| "no answer in 4 seconds".to_owned())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_binds_ask_loopback() {
        assert_eq!(target_of("0.0.0.0:8080"), "127.0.0.1:8080");
        assert_eq!(target_of("127.0.0.1:9000"), "127.0.0.1:9000");
        assert_eq!(target_of("[::]:8080"), "127.0.0.1:8080");
        assert_eq!(target_of("[::1]:8080"), "[::1]:8080");
        assert_eq!(target_of(":8080"), "127.0.0.1:8080");
    }

    #[test]
    fn status_line() {
        assert!(is_ok_status(b"HTTP/1.1 200 OK\r\n"));
        assert!(!is_ok_status(b"HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(!is_ok_status(b"garbage"));
        assert!(!is_ok_status(b""));
    }
}
