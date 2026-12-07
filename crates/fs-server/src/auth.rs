use fs_core::{
    CapabilityRegistry, CapabilitySet, FsError, FsResult, Session, SessionId, WorkspaceId,
};
use parking_lot::RwLock;
use rand::RngCore;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone)]
pub struct TokenPrincipal {
    pub token_id: u64,
    pub workspace_id: WorkspaceId,
    pub session_id: SessionId,
    pub capabilities: CapabilitySet,
    pub caller_identity: String,
    pub expires_at: Option<SystemTime>,
}

impl TokenPrincipal {
    pub fn to_session(&self) -> Session {
        Session {
            id: self.session_id,
            workspace_id: self.workspace_id,
            caller_identity: self.caller_identity.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct StoredToken {
    principal: TokenPrincipal,
    revoked: bool,
}

#[derive(Debug, Clone)]
pub struct IssuedToken {
    pub token_id: u64,
    pub secret: String,
    pub workspace_id: WorkspaceId,
    pub session_id: SessionId,
    pub expires_at: Option<SystemTime>,
}

/// Revocable `CapabilityToken` Bearer authentication store integrated with
/// `fs-core::CapabilityRegistry` (`INV-011`, `INV-021`, `ADR-0013`).
pub struct TokenStore {
    caps: Arc<CapabilityRegistry>,
    admin_token_hash: [u8; 32],
    by_hash: RwLock<HashMap<[u8; 32], StoredToken>>,
    by_id: RwLock<HashMap<u64, [u8; 32]>>,
    next_token_id: AtomicU64,
    next_session_id: AtomicU64,
}

impl TokenStore {
    pub fn new(caps: Arc<CapabilityRegistry>, admin_secret: &str) -> Self {
        Self {
            caps,
            admin_token_hash: hash_secret(admin_secret),
            by_hash: RwLock::new(HashMap::new()),
            by_id: RwLock::new(HashMap::new()),
            next_token_id: AtomicU64::new(1),
            next_session_id: AtomicU64::new(1000),
        }
    }

    pub fn issue(
        &self,
        workspace_id: WorkspaceId,
        capabilities: CapabilitySet,
        caller_identity: impl Into<String>,
    ) -> IssuedToken {
        self.issue_with_ttl(workspace_id, capabilities, caller_identity, None)
    }

    pub fn issue_with_ttl(
        &self,
        workspace_id: WorkspaceId,
        capabilities: CapabilitySet,
        caller_identity: impl Into<String>,
        ttl: Option<Duration>,
    ) -> IssuedToken {
        let expires_at = ttl.map(|d| SystemTime::now() + d);
        self.issue_with_expiry(workspace_id, capabilities, caller_identity, expires_at)
    }

    pub fn issue_with_expiry(
        &self,
        workspace_id: WorkspaceId,
        capabilities: CapabilitySet,
        caller_identity: impl Into<String>,
        expires_at: Option<SystemTime>,
    ) -> IssuedToken {
        let mut raw = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut raw);
        let hex: String = raw.iter().map(|b| format!("{:02x}", b)).collect();
        let secret = format!("hoopa_tok_{}", hex);
        let digest = hash_secret(&secret);

        let token_id = self.next_token_id.fetch_add(1, Ordering::Relaxed);
        let session_id = SessionId(self.next_session_id.fetch_add(1, Ordering::Relaxed));
        let principal = TokenPrincipal {
            token_id,
            workspace_id,
            session_id,
            capabilities,
            caller_identity: caller_identity.into(),
            expires_at,
        };

        self.by_hash.write().insert(
            digest,
            StoredToken {
                principal,
                revoked: false,
            },
        );
        self.by_id.write().insert(token_id, digest);

        IssuedToken {
            token_id,
            secret,
            workspace_id,
            session_id,
            expires_at,
        }
    }

    pub fn authenticate(&self, bearer_secret: &str) -> FsResult<TokenPrincipal> {
        let digest = hash_secret(bearer_secret);
        let g = self.by_hash.read();
        let entry = g
            .get(&digest)
            .ok_or_else(|| FsError::PermissionDenied("invalid capability token".into()))?;
        if entry.revoked {
            return Err(FsError::PermissionDenied(
                "capability token has been revoked".into(),
            ));
        }
        if let Some(exp) = entry.principal.expires_at {
            if SystemTime::now() >= exp {
                self.caps.revoke_session(entry.principal.session_id);
                return Err(FsError::PermissionDenied(
                    "capability token has expired".into(),
                ));
            }
        }
        Ok(entry.principal.clone())
    }

    pub fn revoke(&self, token_id: u64) -> FsResult<()> {
        let digest = self
            .by_id
            .read()
            .get(&token_id)
            .copied()
            .ok_or(FsError::NotFound)?;
        let mut g = self.by_hash.write();
        let rec = g.get_mut(&digest).ok_or(FsError::NotFound)?;
        rec.revoked = true;
        // Propagate revocation immediately to fs-core CapabilityRegistry so open handles fail too.
        self.caps.revoke_session(rec.principal.session_id);
        Ok(())
    }

    pub fn verify_admin(&self, bearer_secret: &str) -> FsResult<()> {
        let candidate = hash_secret(bearer_secret);
        if constant_time_eq(&candidate, &self.admin_token_hash) {
            Ok(())
        } else {
            Err(FsError::PermissionDenied("invalid admin control token".into()))
        }
    }
}

fn hash_secret(secret: &str) -> [u8; 32] {
    *blake3::hash(secret.as_bytes()).as_bytes()
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}
