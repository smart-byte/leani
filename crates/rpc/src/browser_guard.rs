//! Checks that keep a web page from calling JSON-RPC through the visitor's
//! browser.

use std::{collections::BTreeSet, sync::Arc};

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};

use crate::RpcState;

/// Refuse a browser `Origin` other than a loopback or configured one with
/// HTTP 403, on calls and WebSocket upgrades alike, and a call whose body
/// is not declared as JSON with HTTP 415. A hostile page can then neither
/// post a CORS-safelisted `text/plain` or form body nor open a WebSocket,
/// and a JSON body needs a preflight the listener grants to no other origin.
///
/// An origin that may call may read the answer: its preflight is granted
/// and every response names it, as a page's `fetch` requires.
pub(crate) async fn guard_browser_requests(
    State(state): State<Arc<RpcState>>,
    request: Request,
    next: Next,
) -> Response {
    if !origin_allowed(request.headers(), &state.config.allowed_origins) {
        return (
            StatusCode::FORBIDDEN,
            "this Origin may not call JSON-RPC; list it in rpc.allowed_origins",
        )
            .into_response();
    }
    if request.method() == Method::POST && !is_json_content_type(request.headers()) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "JSON-RPC requests need content-type: application/json",
        )
            .into_response();
    }
    let Some(origin) = request.headers().get(header::ORIGIN).cloned() else {
        return next.run(request).await;
    };
    let preflight = request.method() == Method::OPTIONS
        && request
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);
    let mut response = if preflight {
        (
            StatusCode::NO_CONTENT,
            [
                (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST"),
                (header::ACCESS_CONTROL_ALLOW_HEADERS, "content-type"),
                (header::ACCESS_CONTROL_MAX_AGE, "600"),
            ],
        )
            .into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.append(header::VARY, HeaderValue::from_static("origin"));
    response
}

/// Refuse with HTTP 421 a request whose `Host` is a name other than
/// `localhost` or a configured one. A page that rebinds its own name to
/// 127.0.0.1 still sends that name, and its GET carries no `Origin` to
/// refuse it by. An IP address passes, since no rebinding produces one.
/// Mirrors the native API's policy.
pub(crate) async fn guard_host(
    State(state): State<Arc<RpcState>>,
    request: Request,
    next: Next,
) -> Response {
    if !host_allowed(&request, &state.config.allowed_hosts) {
        return (
            StatusCode::MISDIRECTED_REQUEST,
            "this API does not serve the requested Host; list it in rpc.allowed_hosts",
        )
            .into_response();
    }
    next.run(request).await
}

/// Whether every host the request names, in `Host` headers or an absolute
/// target, is an IP address, `localhost`, or allowed. A request that names
/// none, which no browser sends, passes.
fn host_allowed(request: &Request, allowed: &BTreeSet<String>) -> bool {
    let target = request
        .uri()
        .authority()
        .map(axum::http::uri::Authority::host);
    request
        .headers()
        .get_all(header::HOST)
        .iter()
        .map(|host| host.to_str().ok().map(authority_host))
        .chain(target.map(Some))
        .all(|host| {
            host.is_some_and(|host| {
                let host = host.to_ascii_lowercase();
                host == "localhost" || is_ip_address(&host) || allowed.contains(&host)
            })
        })
}

/// A dotted IPv4 address or a bracketed IPv6 one.
fn is_ip_address(host: &str) -> bool {
    host.parse::<std::net::Ipv4Addr>().is_ok()
        || host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .is_some_and(|host| host.parse::<std::net::Ipv6Addr>().is_ok())
}

/// Whether every `Origin` header is a loopback origin on any port or one of
/// `allowed`, where `<scheme>://*` names every extension of a browser: an
/// extension's id differs by installation in some. A request without one is
/// not a cross-origin browser request. Mirrors the native API's policy.
fn origin_allowed(headers: &HeaderMap, allowed: &BTreeSet<String>) -> bool {
    headers.get_all(header::ORIGIN).iter().all(|origin| {
        origin.to_str().is_ok_and(|origin| {
            let origin = origin.to_ascii_lowercase();
            origin
                .strip_prefix("http://")
                .or_else(|| origin.strip_prefix("https://"))
                .is_some_and(|authority| is_loopback_host(authority_host(authority)))
                || allowed.contains(&origin)
                || origin.split_once("://").is_some_and(|(scheme, _)| {
                    scheme.ends_with("-extension") && allowed.contains(&format!("{scheme}://*"))
                })
        })
    })
}

/// The host of a `host[:port]` authority; an IPv6 host keeps its brackets.
fn authority_host(authority: &str) -> &str {
    authority
        .rsplit_once(':')
        .filter(|(host, port)| {
            !port.is_empty()
                && port.bytes().all(|byte| byte.is_ascii_digit())
                && (!host.starts_with('[') || host.ends_with(']'))
        })
        .map_or(authority, |(host, _)| host)
}

fn is_loopback_host(host: &str) -> bool {
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
}

/// Whether the `Content-Type` media type is `application/json`, with any
/// parameters.
fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/json"))
}
