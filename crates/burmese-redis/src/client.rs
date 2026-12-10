//! Opening Redis clients from Celery/kombu-style URLs.
//!
//! `rediss://` connects over TLS (rustls, the system's root certificates).
//! Celery's `ssl_cert_reqs` query parameter is translated: `CERT_NONE`/`none`
//! skips certificate verification (redis-rs's `#insecure`); `CERT_REQUIRED` and
//! `CERT_OPTIONAL` verify (optional is treated as required). Other `ssl_*`
//! parameters (`ssl_ca_certs`, `ssl_certfile`, `ssl_keyfile`, ...) aren't
//! supported yet and are rejected rather than silently ignored.
use crate::RedisConfig;
use redis::AsyncConnectionConfig;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::{ErrorKind, RedisError, RedisResult};
use url::Url;

fn invalid(msg: String) -> RedisError {
    RedisError::from((ErrorKind::InvalidClientConfig, "invalid Redis URL", msg))
}

/// The URL redis-rs should open for a Celery-style `raw` URL.
pub(crate) fn redis_url(raw: &str) -> RedisResult<String> {
    // The parse error never contains the URL (which may hold a password).
    let mut url = Url::parse(raw).map_err(|e| invalid(e.to_string()))?;
    if !url.query_pairs().any(|(k, _)| k.starts_with("ssl_")) {
        return Ok(raw.to_owned());
    }
    let mut insecure = false;
    let mut kept = Vec::new();
    for (k, v) in url.query_pairs() {
        if k == "ssl_cert_reqs" {
            let v = v.to_ascii_lowercase();
            match v.strip_prefix("cert_").unwrap_or(&v) {
                "none" => insecure = true,
                "required" | "optional" => {}
                other => return Err(invalid(format!("unknown ssl_cert_reqs {other:?}"))),
            }
        } else if k.starts_with("ssl_") {
            return Err(invalid(format!("{k} is not supported yet")));
        } else {
            kept.push((k.into_owned(), v.into_owned()));
        }
    }
    if kept.is_empty() {
        url.set_query(None);
    } else {
        url.query_pairs_mut().clear().extend_pairs(kept);
    }
    if insecure && url.scheme() == "rediss" {
        url.set_fragment(Some("insecure"));
    }
    Ok(url.into())
}

/// A redis-rs client for a Celery-style URL.
pub(crate) fn open(raw: &str) -> RedisResult<redis::Client> {
    redis::Client::open(redis_url(raw)?.as_str())
}

// Every connection is configured here, from `RedisConfig`: redis-rs's own
// defaults (500 ms response, 1 s connect) are too short for a stalling Redis.

/// A [`ConnectionManager`] config with `cfg`'s timeouts.
pub(crate) fn manager_config(cfg: &RedisConfig) -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_response_timeout(cfg.socket_timeout)
        .set_connection_timeout(cfg.socket_connect_timeout)
}

/// For `BRPOP`: no response timeout (the caller bounds it with a deadline past
/// the server-side timeout), `cfg`'s connect timeout.
pub(crate) fn blocking_manager_config(cfg: &RedisConfig) -> ConnectionManagerConfig {
    manager_config(cfg).set_response_timeout(None)
}

/// A dedicated connection's config with `cfg`'s timeouts.
pub(crate) fn connection_config(cfg: &RedisConfig) -> AsyncConnectionConfig {
    AsyncConnectionConfig::new()
        .set_response_timeout(cfg.socket_timeout)
        .set_connection_timeout(cfg.socket_connect_timeout)
}

/// The client for `cfg.url` and a [`ConnectionManager`] over it.
pub(crate) async fn connect_manager(
    cfg: &RedisConfig,
) -> RedisResult<(redis::Client, ConnectionManager)> {
    let client = open(&cfg.url)?;
    let conn = ConnectionManager::new_with_config(client.clone(), manager_config(cfg)).await?;
    Ok((client, conn))
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::ConnectionAddr;

    fn addr(url: &str) -> ConnectionAddr {
        open(url).unwrap().get_connection_info().addr().clone()
    }

    #[test]
    fn plain_redis_is_untouched() {
        assert_eq!(
            redis_url("redis://:pw@h:6379/2").unwrap(),
            "redis://:pw@h:6379/2"
        );
        assert!(matches!(addr("redis://h:6379/0"), ConnectionAddr::Tcp(h, 6379) if h == "h"));
    }

    #[test]
    fn rediss_is_tls_and_verifies_by_default() {
        let a = addr("rediss://h:6380/0");
        assert!(
            matches!(&a, ConnectionAddr::TcpTls { host, port: 6380, insecure: false, .. } if host == "h"),
            "{a:?}"
        );
        let a = addr("rediss://h:6380/0?ssl_cert_reqs=CERT_REQUIRED");
        assert!(
            matches!(
                a,
                ConnectionAddr::TcpTls {
                    insecure: false,
                    ..
                }
            ),
            "{a:?}"
        );
        let a = addr("rediss://h:6380/0?ssl_cert_reqs=optional");
        assert!(
            matches!(
                a,
                ConnectionAddr::TcpTls {
                    insecure: false,
                    ..
                }
            ),
            "{a:?}"
        );
    }

    #[test]
    fn cert_none_is_insecure() {
        for reqs in ["CERT_NONE", "none"] {
            let url = format!("rediss://:pw@h:6380/1?ssl_cert_reqs={reqs}");
            assert_eq!(redis_url(&url).unwrap(), "rediss://:pw@h:6380/1#insecure");
            let a = addr(&url);
            assert!(
                matches!(a, ConnectionAddr::TcpTls { insecure: true, .. }),
                "{a:?}"
            );
        }
    }

    /// No TLS Redis in CI: against a server that hangs up at once, a TLS
    /// connect must fail with an error (not panic for want of a rustls crypto
    /// provider), verifying and insecure alike.
    #[tokio::test]
    async fn tls_connect_fails_cleanly_without_a_tls_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                drop(sock);
            }
        });
        for q in ["", "?ssl_cert_reqs=CERT_NONE"] {
            let client = open(&format!("rediss://localhost:{port}/0{q}")).unwrap();
            assert!(client.get_multiplexed_async_connection().await.is_err());
        }
    }

    #[test]
    fn other_query_params_are_kept() {
        assert_eq!(
            redis_url("rediss://h/0?protocol=resp3&ssl_cert_reqs=required").unwrap(),
            "rediss://h/0?protocol=resp3"
        );
    }

    #[test]
    fn unsupported_ssl_params_are_rejected_without_echoing_the_url() {
        let e = redis_url("rediss://:secret@h/0?ssl_ca_certs=/ca.pem").unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("ssl_ca_certs is not supported"), "{msg}");
        assert!(!msg.contains("secret"), "{msg}");
        assert!(redis_url("rediss://h/0?ssl_cert_reqs=maybe").is_err());
    }
}
