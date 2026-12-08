use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use fs_core::ChangeFeedFilter;
use serde::Deserialize;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

use crate::auth::TokenPrincipal;
use crate::mcp::protocol::{JsonRpcRequest, JsonRpcResponse};
use crate::mcp::tools::{call_tool, list_tools};
use crate::state::DaemonState;

pub async fn handle_jsonrpc_message(
    state: &Arc<DaemonState>,
    principal: &TokenPrincipal,
    req: JsonRpcRequest,
) -> Option<JsonRpcResponse> {
    let Some(id) = req.id else {
        // JSON-RPC notifications (no id) require no response.
        return None;
    };
    if req.jsonrpc != "2.0" {
        return Some(JsonRpcResponse::err(
            id,
            -32600,
            "jsonrpc version must be 2.0",
            None,
        ));
    }

    match req.method.as_str() {
        "initialize" => Some(JsonRpcResponse::ok(
            id,
            json!({
                "protocolVersion": "2025-03-26",
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": { "name": "hoopafs-mcp", "version": "0.1.0" }
            }),
        )),
        "ping" => Some(JsonRpcResponse::ok(id, json!({}))),
        "tools/list" => Some(JsonRpcResponse::ok(id, json!({ "tools": list_tools() }))),
        "tools/call" => {
            let params = req.params.unwrap_or(Value::Null);
            let Some(name) = params.get("name").and_then(|v| v.as_str()) else {
                return Some(JsonRpcResponse::err(
                    id,
                    -32602,
                    "missing tool name",
                    None,
                ));
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let tool_res = call_tool(state, principal, name, args).await;
            let val = serde_json::to_value(tool_res).unwrap_or(Value::Null);
            Some(JsonRpcResponse::ok(id, val))
        }
        other => Some(JsonRpcResponse::err(
            id,
            -32601,
            format!("method not found: {}", other),
            None,
        )),
    }
}

/// Runs newline-delimited JSON-RPC 2.0 MCP server over `stdio` (or any async stream pair).
pub async fn run_mcp_stdio<R, W>(
    state: Arc<DaemonState>,
    principal: TokenPrincipal,
    mut reader: R,
    mut writer: W,
) -> std::io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<JsonRpcRequest>(trimmed) {
            Ok(req) => handle_jsonrpc_message(&state, &principal, req).await,
            Err(e) => Some(JsonRpcResponse::err(
                Value::Null,
                -32700,
                format!("parse error: {}", e),
                None,
            )),
        };
        if let Some(r) = resp {
            let encoded = serde_json::to_string(&r)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
            writer.write_all(encoded.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            writer.flush().await?;
        }
    }
    Ok(())
}

/// MCP Streamable HTTP (`POST /mcp`) handler enforcing `CapabilityToken` Bearer authentication.
pub async fn mcp_http_handler(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(auth_hdr) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": "missing Authorization Bearer token" })),
        )
            .into_response();
    };
    let Some(token) = auth_hdr.strip_prefix("Bearer ").map(str::trim) else {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": "invalid Authorization scheme" })),
        )
            .into_response();
    };
    let principal = match state.tokens.authenticate(token) {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };

    let req: JsonRpcRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            let err_resp = JsonRpcResponse::err(
                Value::Null,
                -32700,
                format!("parse error: {}", e),
                None,
            );
            return (StatusCode::BAD_REQUEST, axum::Json(err_resp)).into_response();
        }
    };

    let session_hdr = headers
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| format!("mcp-sess-{}", principal.session_id.0));

    match handle_jsonrpc_message(&state, &principal, req).await {
        Some(resp) => {
            let mut out = (StatusCode::OK, axum::Json(resp)).into_response();
            if let Ok(hv) = HeaderValue::from_str(&session_hdr) {
                out.headers_mut().insert("Mcp-Session-Id", hv);
            }
            out
        }
        None => {
            let mut out = StatusCode::ACCEPTED.into_response();
            if let Ok(hv) = HeaderValue::from_str(&session_hdr) {
                out.headers_mut().insert("Mcp-Session-Id", hv);
            }
            out
        }
    }
}

#[derive(Deserialize, Default)]
pub struct McpSseQuery {
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub buffer: Option<usize>,
    #[serde(default)]
    pub max_events: Option<usize>,
}

/// MCP Streamable HTTP (`GET /mcp`) SSE push notification stream emitting JSON-RPC 2.0
/// `notifications/hoopafs/change_feed` notifications (including `ResyncRequired`, `EVT-001` P1).
pub async fn mcp_sse_handler(
    State(state): State<Arc<DaemonState>>,
    headers: HeaderMap,
    Query(q): Query<McpSseQuery>,
) -> Response {
    let Some(auth_hdr) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": "missing Authorization Bearer token" })),
        )
            .into_response();
    };
    let Some(token) = auth_hdr.strip_prefix("Bearer ").map(str::trim) else {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": "invalid Authorization scheme" })),
        )
            .into_response();
    };
    let principal = match state.tokens.authenticate(token) {
        Ok(p) => p,
        Err(e) => {
            return (
                StatusCode::FORBIDDEN,
                axum::Json(json!({ "error": e.to_string() })),
            )
                .into_response();
        }
    };
    let Ok(entry) = state.workspaces.get(principal.workspace_id) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "workspace not found" })),
        )
            .into_response();
    };

    let mut filter = ChangeFeedFilter::default();
    if let Some(p) = q.prefix.filter(|s| !s.is_empty()) {
        filter.path_prefixes.push(p);
    }
    if let Some(k) = q.kind.filter(|s| !s.is_empty()) {
        filter.event_kinds.push(k);
    }
    let cap = q.buffer.unwrap_or(fs_core::DEFAULT_FEED_BUFFER_CAPACITY).max(1);
    let sub_id = state.core.ver().subscribe_feed(entry.workspace.branch_id, filter, cap);
    let max_events = q.max_events;

    struct McpSubGuard {
        state: Arc<DaemonState>,
        sub_id: u64,
    }
    impl Drop for McpSubGuard {
        fn drop(&mut self) {
            self.state.core.ver().unsubscribe_feed(self.sub_id);
        }
    }

    let stream = futures_util::stream::unfold(
        (
            Arc::clone(&state),
            sub_id,
            Vec::new(),
            0usize,
            max_events,
            McpSubGuard {
                state: Arc::clone(&state),
                sub_id,
            },
        ),
        |(state, sub_id, mut pending, mut sent, max_events, guard)| async move {
            if let Some(max) = max_events {
                if sent >= max {
                    return None;
                }
            }
            loop {
                if pending.is_empty() {
                    if let Ok(polled) = state.core.ver().poll_feed(sub_id, 64) {
                        pending.extend(polled);
                    }
                }
                if !pending.is_empty() {
                    let notice = pending.remove(0);
                    let notif = json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/hoopafs/change_feed",
                        "params": notice,
                    });
                    let data = serde_json::to_string(&notif).unwrap_or_else(|_| "{}".into());
                    sent += 1;
                    return Some((
                        Ok::<Event, Infallible>(Event::default().event("message").data(data)),
                        (state, sub_id, pending, sent, max_events, guard),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        },
    );

    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}
