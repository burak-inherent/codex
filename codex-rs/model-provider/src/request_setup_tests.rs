//! Responses transports share one HTTP client while its inputs are unchanged.

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use codex_http_client::HttpTransport;
use codex_http_client::OutboundProxyPolicy;
use codex_http_client::Request;
use codex_model_provider_info::WireApi;
use codex_model_provider_info::create_oss_provider_with_base_url;
use http::Method;
use pretty_assertions::assert_eq;

use super::*;
use crate::create_model_provider;

/// Answers every bodyless request on a kept-alive connection and counts the connections.
fn serve_keep_alive(listener: TcpListener, connections: Arc<AtomicUsize>) {
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        connections.fetch_add(1, Ordering::SeqCst);
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let mut head = Vec::new();
            while let Ok(n @ 1..) = stream.read(&mut buf) {
                head.extend_from_slice(&buf[..n]);
                if head.ends_with(b"\r\n\r\n") {
                    head.clear();
                    let ok = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
                    stream.write_all(ok).unwrap();
                }
            }
        });
    }
}

#[tokio::test]
async fn cached_transport_reuses_its_connection_until_the_factory_changes() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&connections);
    std::thread::spawn(move || serve_keep_alive(listener, counter));
    let provider = create_model_provider(
        create_oss_provider_with_base_url(&base_url, WireApi::Responses),
        /*auth_manager*/ None,
    );
    let mut request = crate::resolve_request(
        provider.as_ref(),
        /*scope*/ None,
        /*routing*/ None,
        HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault),
    )
    .await
    .unwrap();
    let cache = HttpClientCache::default();
    let url = format!("{base_url}/responses");
    let mut connections_after_each_call = Vec::new();
    for protect_headers in [false, false, true, true] {
        if protect_headers {
            request.http_client_factory =
                HttpClientFactory::new(OutboundProxyPolicy::ReqwestDefault)
                    .with_sensitive_header_protection();
        }
        let transport = request
            .http_transport_with_cache("responses", &cache)
            .unwrap();
        let response = transport
            .execute(Request::new(Method::GET, url.clone()))
            .await
            .unwrap();
        assert_eq!(response.body.as_ref(), b"ok");
        connections_after_each_call.push(connections.load(Ordering::SeqCst));
    }

    assert_eq!(connections_after_each_call, vec![1, 1, 2, 2]);
}
