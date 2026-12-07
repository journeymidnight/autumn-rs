//! Which HTTP requests the dashboard serves. It has no authentication, so a
//! page in the operator's browser must not drive it: a cross-site form post
//! (CSRF) is refused by its content type or its Origin, and a page served
//! from a name that resolves to the dashboard (DNS rebinding) by its Host.

use axum::http::{header, HeaderMap, Method};

/// Why a request is refused, or `None` to serve it. `allowed` are host names
/// served besides IP literals and `localhost` (`--allowed-hosts`).
pub fn refusal(method: &Method, headers: &HeaderMap, allowed: &[String]) -> Option<&'static str> {
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return Some("no Host header");
    };
    if !host_allowed(host, allowed) {
        return Some("Host is not an IP address, localhost or an --allowed-hosts name");
    }
    if method == Method::GET || method == Method::HEAD {
        return None;
    }
    let json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("application/json"));
    if !json {
        return Some("a change must be sent as application/json");
    }
    match headers.get(header::ORIGIN).map(|v| v.to_str()) {
        None => None,
        Some(Ok(o)) if o == format!("http://{host}") || o == format!("https://{host}") => None,
        Some(_) => Some("Origin is not this dashboard"),
    }
}

fn host_allowed(host: &str, allowed: &[String]) -> bool {
    // `[v6]:port`, `name:port` or a bare name or address.
    let name = if let Some(rest) = host.strip_prefix('[') {
        match rest.split_once(']') {
            Some((v6, _)) => return v6.parse::<std::net::Ipv6Addr>().is_ok(),
            None => return false,
        }
    } else {
        host.rsplit_once(':').map_or(host, |(n, _)| n)
    };
    name.parse::<std::net::Ipv4Addr>().is_ok()
        || name.eq_ignore_ascii_case("localhost")
        || allowed.iter().any(|a| a.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(pairs: &[(header::HeaderName, &str)]) -> HeaderMap {
        let mut m = HeaderMap::new();
        for (k, v) in pairs {
            m.insert(k.clone(), v.parse().unwrap());
        }
        m
    }

    #[test]
    fn hosts_served() {
        let allowed = vec!["dash.example".to_string()];
        for host in ["127.0.0.1:8799", "10.0.0.5", "[::1]:8799", "localhost:8799", "LOCALHOST", "dash.example:443"] {
            assert_eq!(refusal(&Method::GET, &h(&[(header::HOST, host)]), &allowed), None, "{host}");
        }
        for host in ["evil.example", "evil.example:8799", "127.0.0.1.evil.example", "[::1", ""] {
            assert!(refusal(&Method::GET, &h(&[(header::HOST, host)]), &allowed).is_some(), "{host}");
        }
        assert!(refusal(&Method::GET, &HeaderMap::new(), &allowed).is_some(), "no Host");
    }

    #[test]
    fn a_change_from_another_site_is_refused() {
        let host = (header::HOST, "127.0.0.1:8799");
        let json = (header::CONTENT_TYPE, "application/json");
        // What the page sends.
        assert_eq!(refusal(&Method::POST, &h(&[host.clone(), json.clone(), (header::ORIGIN, "http://127.0.0.1:8799")]), &[]), None);
        assert_eq!(refusal(&Method::POST, &h(&[host.clone(), (header::CONTENT_TYPE, "application/json; charset=utf-8")]), &[]), None);
        // A form post from another site needs no preflight.
        assert!(refusal(&Method::POST, &h(&[host.clone(), (header::CONTENT_TYPE, "text/plain"), (header::ORIGIN, "http://evil.example")]), &[]).is_some());
        assert!(refusal(&Method::POST, &h(&[host.clone()]), &[]).is_some(), "no content type");
        assert!(refusal(&Method::POST, &h(&[host, json, (header::ORIGIN, "http://evil.example")]), &[]).is_some());
    }
}
