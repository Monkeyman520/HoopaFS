use std::collections::VecDeque;

use crate::error::{FsError, FsResult};
use crate::isolation::{Session, Workspace};
use crate::profile::PortabilityProfile;
use crate::traits::MetadataStore;
use crate::types::{BranchId, InodeId, NodeKind, ROOT_INODE_ID, ReaddirCookie};

const MAX_SYMLINK_DEPTH: usize = 40;

const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Logical Namespace enforcing root containment and symlink boundary checks (INV-012).
#[derive(Debug, Clone)]
pub struct Namespace {
    pub root_inode: InodeId,
    pub portability: PortabilityProfile,
}

impl Default for Namespace {
    fn default() -> Self {
        Self {
            root_inode: ROOT_INODE_ID,
            portability: PortabilityProfile::Native,
        }
    }
}

impl Namespace {
    pub fn new(root_inode: InodeId, portability: PortabilityProfile) -> Self {
        Self {
            root_inode,
            portability,
        }
    }

    /// Validates filename syntax against VFS rules and `PortabilityProfile` without querying `MetadataStore`.
    pub fn validate_name_syntax(&self, name: &str) -> FsResult<()> {
        if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
            return Err(FsError::InvalidArgument(format!(
                "invalid entry name {:?}",
                name
            )));
        }
        if self.portability == PortabilityProfile::Portable {
            if name.ends_with(' ') || name.ends_with('.') {
                return Err(FsError::PortabilityViolation(format!(
                    "portable profile forbids trailing dot or space in {:?}",
                    name
                )));
            }
            for ch in name.chars() {
                if ch < '\x20' || matches!(ch, '<' | '>' | ':' | '"' | '\\' | '|' | '?' | '*') {
                    return Err(FsError::PortabilityViolation(format!(
                        "portable profile forbids character {:?} in {:?}",
                        ch, name
                    )));
                }
            }
            let stem = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
            if WINDOWS_RESERVED_NAMES.contains(&stem.as_str()) {
                return Err(FsError::PortabilityViolation(format!(
                    "portable profile forbids Windows reserved name {:?}",
                    name
                )));
            }
        }
        Ok(())
    }

    /// Validates a single filename against basic VFS rules and `PortabilityProfile` (INV-018).
    pub fn validate_name(
        &self,
        meta: &dyn MetadataStore,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
        self.validate_name_syntax(name)?;
        if self.portability == PortabilityProfile::Portable {
            // Check case-insensitive sibling collision without scanning blindly past limit
            let mut cookie: Option<ReaddirCookie> = None;
            let lower = name.to_ascii_lowercase();
            loop {
                let page = meta.readdir(branch, parent, cookie.as_ref(), 256)?;
                for entry in &page.entries {
                    if entry.name != name && entry.name.to_ascii_lowercase() == lower {
                        return Err(FsError::PortabilityViolation(format!(
                            "portable profile detected case-insensitive collision between {:?} and {:?}",
                            name, entry.name
                        )));
                    }
                }
                if page.next_cookie.is_none() {
                    break;
                }
                cookie = page.next_cookie;
            }
        }
        Ok(())
    }

    /// Validates session-to-workspace ownership binding (`INV-011`, `INV-021`).
    pub fn check_session_workspace(ws: &Workspace, sess: &Session) -> FsResult<()> {
        if sess.workspace_id != ws.id {
            return Err(FsError::PermissionDenied(format!(
                "session {:?} is bound to workspace {:?}, not {:?}",
                sess.id, sess.workspace_id, ws.id
            )));
        }
        Ok(())
    }

    /// Validates a symlink target string against basic VFS and portability constraints.
    pub fn validate_symlink_target(&self, target: &str) -> FsResult<()> {
        if target.is_empty() || target.contains('\0') {
            return Err(FsError::InvalidArgument(format!(
                "invalid symlink target {:?}",
                target
            )));
        }
        if self.portability == PortabilityProfile::Portable {
            for ch in target.chars() {
                if ch < '\x20' {
                    return Err(FsError::PortabilityViolation(format!(
                        "portable profile forbids control character {:?} in symlink target",
                        ch
                    )));
                }
            }
        }
        Ok(())
    }

    /// Resolves a path strictly inside `self.root_inode`, preventing `..` or multi-hop symlinks
    /// from escaping the logical namespace root (INV-012).
    pub fn resolve_inode(
        &self,
        meta: &dyn MetadataStore,
        branch: BranchId,
        path: &str,
        follow_last_symlink: bool,
    ) -> FsResult<InodeId> {
        let mut queue: VecDeque<String> = path
            .split('/')
            .filter(|c| !c.is_empty() && *c != ".")
            .map(str::to_string)
            .collect();
        let mut stack: Vec<InodeId> = vec![self.root_inode];
        let mut depth = 0usize;

        while let Some(comp) = queue.pop_front() {
            if comp.is_empty() || comp == "." {
                continue;
            }
            if comp == ".." {
                if stack.len() <= 1 {
                    return Err(FsError::NamespaceEscape(format!(
                        "path {:?} escapes namespace root",
                        path
                    )));
                }
                stack.pop();
                continue;
            }

            let parent = *stack.last().unwrap();
            let target = meta
                .lookup_dentry(branch, parent, &comp)?
                .ok_or(FsError::NotFound)?;
            let node = meta.get_inode(branch, target)?.ok_or(FsError::NotFound)?;
            let is_last = queue.is_empty();

            if node.kind == NodeKind::Symlink && (!is_last || follow_last_symlink) {
                depth += 1;
                if depth > MAX_SYMLINK_DEPTH {
                    return Err(FsError::InvalidArgument("symlink loop detected".into()));
                }
                let sym = node
                    .symlink_target
                    .ok_or_else(|| FsError::CorruptionDetected("symlink missing target".into()))?;
                if sym.is_empty() || sym.contains('\0') {
                    return Err(FsError::InvalidArgument("invalid symlink target".into()));
                }
                if sym.starts_with('/') {
                    // Absolute symlink resolves from logical namespace root, never host root.
                    stack.truncate(1);
                }
                let sym_parts: Vec<&str> = sym
                    .split('/')
                    .filter(|c| !c.is_empty() && *c != ".")
                    .collect();
                for part in sym_parts.into_iter().rev() {
                    queue.push_front(part.to_string());
                }
                continue;
            }

            if !is_last && node.kind != NodeKind::Dir {
                return Err(FsError::NotADirectory);
            }
            stack.push(target);
        }

        Ok(*stack.last().unwrap())
    }

    /// Resolves `(parent_inode, leaf_name)` for creation/unlink/rename without following final symlink.
    pub fn resolve_parent(
        &self,
        meta: &dyn MetadataStore,
        branch: BranchId,
        path: &str,
    ) -> FsResult<(InodeId, String)> {
        let trimmed = path.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "/" {
            return Err(FsError::InvalidArgument("root path has no parent".into()));
        }
        let (parent_str, leaf) = match trimmed.rsplit_once('/') {
            Some((p, l)) => (if p.is_empty() { "/" } else { p }, l),
            None => ("/", trimmed),
        };
        if leaf.is_empty() || leaf == "." || leaf == ".." {
            if leaf == ".." {
                // Check if parent escapes
                let _ = self.resolve_inode(meta, branch, trimmed, false)?;
            }
            return Err(FsError::InvalidArgument(format!(
                "invalid target leaf name {:?}",
                leaf
            )));
        }
        let parent_id = self.resolve_inode(meta, branch, parent_str, true)?;
        let parent_meta = meta
            .get_inode(branch, parent_id)?
            .ok_or(FsError::NotFound)?;
        if parent_meta.kind != NodeKind::Dir {
            return Err(FsError::NotADirectory);
        }
        Ok((parent_id, leaf.to_string()))
    }
}
