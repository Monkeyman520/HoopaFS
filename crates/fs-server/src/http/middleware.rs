use axum::Json;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use fs_core::FsError;
use serde_json::{Value, json};

use crate::auth::TokenPrincipal;
use crate::state::DaemonState;

pub struct ApiError(pub FsError);

impl From<FsError> for ApiError {
    fn from(e: FsError) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = match &self.0 {
            FsError::PermissionDenied(_)
            | FsError::DecryptionFailed(_)
            | FsError::KeyLocked(_) => (StatusCode::FORBIDDEN, "EACCES"),
            FsError::NamespaceEscape(_) => (StatusCode::FORBIDDEN, "EACCES_ESCAPE"),
            FsError::NotFound => (StatusCode::NOT_FOUND, "ENOENT"),
            FsError::AlreadyExists => (StatusCode::CONFLICT, "EEXIST"),
            FsError::NotEmpty => (StatusCode::CONFLICT, "ENOTEMPTY"),
            FsError::Conflict(_)
            | FsError::MergeConflict(_)
            | FsError::SyncDiverged(_) => (StatusCode::CONFLICT, "ECONFLICT"),
            FsError::StaleEpoch => (StatusCode::GONE, "ESTALE"),
            FsError::StaleLease { .. } => (StatusCode::GONE, "EFENCED"),
            FsError::NotLeader { .. } => (StatusCode::SERVICE_UNAVAILABLE, "ENOTLEADER"),
            FsError::WrongShard { .. } => (StatusCode::MISDIRECTED_REQUEST, "EWRONGSHARD"),
            FsError::CrossShardNotSupported(_) => (StatusCode::CONFLICT, "EXDEV"),
            FsError::QuorumUnavailable(_) => (StatusCode::SERVICE_UNAVAILABLE, "EQUORUM"),
            FsError::ResyncRequired => (StatusCode::GONE, "ERESYNC"),
            FsError::QuotaExceeded(_) => (StatusCode::TOO_MANY_REQUESTS, "EDQUOT"),
            FsError::RateLimited(_) => (StatusCode::TOO_MANY_REQUESTS, "EAGAIN"),
            FsError::WouldBlock(_) => (StatusCode::CONFLICT, "EAGAIN"),
            FsError::TooManyLinks => (StatusCode::BAD_REQUEST, "EMLINK"),
            FsError::NoSpace => (StatusCode::INSUFFICIENT_STORAGE, "ENOSPC"),
            FsError::NotSupported | FsError::CapabilityUnsupported(_) => {
                (StatusCode::NOT_IMPLEMENTED, "ENOTSUP")
            }
            FsError::InvalidArgument(_)
            | FsError::PortabilityViolation(_)
            | FsError::RenameCycle
            | FsError::NotADirectory
            | FsError::IsADirectory => (StatusCode::BAD_REQUEST, "EINVAL"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "EIO"),
        };
        (
            status,
            Json(json!({ "code": code, "error": self.0.to_string() })),
        )
            .into_response()
    }
}

pub fn extract_bearer(headers: &HeaderMap) -> Result<&str, (StatusCode, Json<Value>)> {
    let hdr = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "code": "EUNAUTH", "error": "missing Authorization Bearer token" })),
            )
        })?;
    hdr.strip_prefix("Bearer ").map(str::trim).ok_or_else(|| {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "code": "EUNAUTH", "error": "invalid Authorization scheme" })),
        )
    })
}

pub fn auth_principal(
    state: &DaemonState,
    headers: &HeaderMap,
) -> Result<TokenPrincipal, (StatusCode, Json<Value>)> {
    let secret = extract_bearer(headers)?;
    state.tokens.authenticate(secret).map_err(|e| {
        (
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "EACCES", "error": e.to_string() })),
        )
    })
}

pub fn auth_admin(
    state: &DaemonState,
    headers: &HeaderMap,
) -> Result<(), (StatusCode, Json<Value>)> {
    let secret = extract_bearer(headers)?;
    state.tokens.verify_admin(secret).map_err(|e| {
        (
            StatusCode::FORBIDDEN,
            Json(json!({ "code": "EACCES", "error": e.to_string() })),
        )
    })
}
