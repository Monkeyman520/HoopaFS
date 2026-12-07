use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

use crate::error::{FsError, FsResult};
use crate::types::{SessionId, WorkspaceId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitySet {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub delete: bool,
    pub version_admin: bool,
}

impl CapabilitySet {
    pub fn read_only() -> Self {
        Self {
            read: true,
            write: false,
            create: false,
            delete: false,
            version_admin: false,
        }
    }

    pub fn read_write() -> Self {
        Self {
            read: true,
            write: true,
            create: true,
            delete: true,
            version_admin: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredCap {
    Read,
    Write,
    Create,
    Delete,
    VersionAdmin,
}

#[derive(Debug, Default)]
pub struct CapabilityRegistry {
    revoked_sessions: RwLock<HashSet<SessionId>>,
    revoked_workspaces: RwLock<HashSet<WorkspaceId>>,
}

impl CapabilityRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn revoke_session(&self, session_id: SessionId) {
        self.revoked_sessions.write().insert(session_id);
    }

    pub fn revoke_workspace(&self, workspace_id: WorkspaceId) {
        self.revoked_workspaces.write().insert(workspace_id);
    }

    pub fn check(
        &self,
        workspace_id: WorkspaceId,
        session_id: SessionId,
        caps: &CapabilitySet,
        req: RequiredCap,
    ) -> FsResult<()> {
        if self.revoked_workspaces.read().contains(&workspace_id)
            || self.revoked_sessions.read().contains(&session_id)
        {
            return Err(FsError::PermissionDenied(
                "capability revoked for workspace or session".into(),
            ));
        }
        let ok = match req {
            RequiredCap::Read => caps.read,
            RequiredCap::Write => caps.write,
            RequiredCap::Create => caps.create,
            RequiredCap::Delete => caps.delete,
            RequiredCap::VersionAdmin => caps.version_admin,
        };
        if !ok {
            return Err(FsError::PermissionDenied(format!(
                "missing required capability {:?}",
                req
            )));
        }
        Ok(())
    }
}
