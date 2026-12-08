use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use fs_core::{FsError, FsResult, NodeId, OperationId};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use crate::transport::{
    ClusterHandler, ClusterRpcRequest, ClusterRpcResponse, ClusterTransport, decode_binary_frame,
    encode_binary_frame,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireRpcEnvelope {
    from: NodeId,
    req: ClusterRpcRequest,
}

#[derive(Clone)]
struct RouterState {
    handler: Arc<dyn ClusterHandler>,
}

/// Builds an `axum::Router` exposing `/internal/cluster/rpc` (JSON) and
/// `/internal/cluster/frame` (`HCLF` length-prefixed binary frames).
pub fn cluster_rpc_router(handler: Arc<dyn ClusterHandler>) -> Router {
    let st = RouterState { handler };
    Router::new()
        .route("/internal/cluster/rpc", post(handle_rpc_http))
        .route("/internal/cluster/frame", post(handle_frame_http))
        .with_state(st)
}

async fn handle_rpc_http(
    State(state): State<RouterState>,
    Json(env): Json<WireRpcEnvelope>,
) -> Response {
    let h = Arc::clone(&state.handler);
    let res = tokio::task::spawn_blocking(move || h.handle_rpc(env.from, env.req)).await;
    match res {
        Ok(Ok(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(Err(err)) => (StatusCode::OK, Json(ClusterRpcResponse::Error(err))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ClusterRpcResponse::Error(FsError::Io(e.to_string()))),
        )
            .into_response(),
    }
}

async fn handle_frame_http(State(state): State<RouterState>, body: Bytes) -> Response {
    let payload = match decode_binary_frame(&body) {
        Ok(p) => p.to_vec(),
        Err(e) => {
            return (StatusCode::BAD_REQUEST, e.to_string()).into_response();
        }
    };
    let env: WireRpcEnvelope = match serde_json::from_slice(&payload) {
        Ok(v) => v,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, e.to_string()).into_response();
        }
    };
    let h = Arc::clone(&state.handler);
    let res = tokio::task::spawn_blocking(move || h.handle_rpc(env.from, env.req)).await;
    let resp = match res {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => ClusterRpcResponse::Error(e),
        Err(e) => ClusterRpcResponse::Error(FsError::Io(e.to_string())),
    };
    let resp_bytes = serde_json::to_vec(&resp).unwrap_or_default();
    match encode_binary_frame(&resp_bytes) {
        Ok(framed) => (StatusCode::OK, framed).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// Real loopback/LAN TCP/HTTP1.1 `ClusterTransport` reusing `axum`/`tokio` servers
/// without `protoc`/`tonic` dependencies (`ADR-0018`).
#[derive(Debug, Clone)]
pub struct HttpClusterTransport {
    peers: Arc<RwLock<HashMap<NodeId, String>>>,
    timeout: Duration,
    use_binary_frames: bool,
}

impl Default for HttpClusterTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpClusterTransport {
    pub fn new() -> Self {
        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
            timeout: Duration::from_secs(10),
            use_binary_frames: false,
        }
    }

    pub fn with_binary_frames(mut self, enabled: bool) -> Self {
        self.use_binary_frames = enabled;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn register_peer(&self, node_id: NodeId, base_url: impl Into<String>) {
        let normalized = base_url.into().trim_end_matches('/').to_string();
        self.peers.write().insert(node_id, normalized);
    }

    pub fn remove_peer(&self, node_id: NodeId) {
        self.peers.write().remove(&node_id);
    }

    pub fn peer_url(&self, node_id: NodeId) -> Option<String> {
        self.peers.read().get(&node_id).cloned()
    }

    fn post_http(
        &self,
        base_url: &str,
        path: &str,
        content_type: &str,
        body: &[u8],
        op_id: Option<OperationId>,
    ) -> FsResult<Vec<u8>> {
        let hp = base_url
            .strip_prefix("http://")
            .ok_or_else(|| FsError::InvalidArgument(format!("expected http:// url, got {base_url}")))?;
        let mut stream = TcpStream::connect(hp)
            .map_err(|e| FsError::Io(format!("cluster tcp connect {hp}: {e}")))?;
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));

        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: {hp}\r\nContent-Type: {content_type}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream
            .write_all(head.as_bytes())
            .and_then(|_| stream.write_all(body))
            .map_err(|e| FsError::Io(format!("cluster tcp write {hp}: {e}")))?;

        let mut raw = Vec::new();
        if let Err(e) = stream.read_to_end(&mut raw) {
            if let Some(oid) = op_id {
                return Err(FsError::UnknownOutcome(oid));
            }
            return Err(FsError::Io(format!("cluster tcp read {hp}: {e}")));
        }

        let Some(split) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
            if let Some(oid) = op_id {
                return Err(FsError::UnknownOutcome(oid));
            }
            return Err(FsError::Io("malformed HTTP response from cluster peer".into()));
        };
        let header_str = String::from_utf8_lossy(&raw[..split]);
        let status: u16 = header_str
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse().ok())
            .unwrap_or(500);
        let resp_body = raw[split + 4..].to_vec();
        if !(200..300).contains(&status) {
            return Err(FsError::Io(format!(
                "cluster HTTP peer returned status {status}: {}",
                String::from_utf8_lossy(&resp_body)
            )));
        }
        Ok(resp_body)
    }
}

impl ClusterTransport for HttpClusterTransport {
    fn send_rpc(
        &self,
        from: NodeId,
        to: NodeId,
        req: ClusterRpcRequest,
    ) -> FsResult<ClusterRpcResponse> {
        let base_url = self
            .peer_url(to)
            .ok_or_else(|| FsError::Io(format!("unknown cluster peer {:?}", to)))?;
        let op_id = req.mutation_op_id();
        let env = WireRpcEnvelope { from, req };
        let json_bytes = serde_json::to_vec(&env).map_err(|e| FsError::Io(e.to_string()))?;

        let resp: ClusterRpcResponse = if self.use_binary_frames {
            let framed = encode_binary_frame(&json_bytes)?;
            let resp_raw = self.post_http(
                &base_url,
                "/internal/cluster/frame",
                "application/octet-stream",
                &framed,
                op_id,
            )?;
            let decoded = decode_binary_frame(&resp_raw)?;
            serde_json::from_slice(decoded).map_err(|e| FsError::CorruptionDetected(e.to_string()))?
        } else {
            let resp_raw = self.post_http(
                &base_url,
                "/internal/cluster/rpc",
                "application/json",
                &json_bytes,
                op_id,
            )?;
            serde_json::from_slice(&resp_raw)
                .map_err(|e| FsError::CorruptionDetected(e.to_string()))?
        };

        if let ClusterRpcResponse::Error(err) = resp {
            return Err(err);
        }
        Ok(resp)
    }

    fn send_binary_frame(&self, from: NodeId, to: NodeId, payload: bytes::Bytes) -> FsResult<bytes::Bytes> {
        let _ = (from, to);
        let framed = encode_binary_frame(&payload)?;
        let decoded = decode_binary_frame(&framed)?;
        Ok(bytes::Bytes::copy_from_slice(decoded))
    }
}
