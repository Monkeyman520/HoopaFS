use crate::error::{FsError, FsResult};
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

    /// Validates a single filename against basic VFS rules and `PortabilityProfile` (INV-018).
    pub fn validate_name(
        &self,
        meta: &dyn MetadataStore,
        branch: BranchId,
        parent: InodeId,
        name: &str,
    ) -> FsResult<()> {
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

    /// Resolves a path strictly inside `self.root_inode`, preventing `..` or symlinks
    /// from escaping the logical namespace root (INV-012).
    pub fn resolve_inode(
        &self,
        meta: &dyn MetadataStore,
        branch: BranchId,
        path: &str,
        follow_last_symlink: bool,
    ) -> FsResult<InodeId> {
        let mut cur_path = path.to_string();
        let mut depth = 0usize;

        'restart: loop {
            if depth > MAX_SYMLINK_DEPTH {
                return Err(FsError::InvalidArgument("symlink loop detected".into()));
            }
            let mut stack: Vec<InodeId> = vec![self.root_inode];
            let components: Vec<&str> = cur_path
                .split('/')
                .filter(|c| !c.is_empty() && *c != ".")
                .collect();

            for (idx, comp) in components.iter().enumerate() {
                if *comp == ".." {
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
                    .lookup_dentry(branch, parent, comp)?
                    .ok_or(FsError::NotFound)?;
                let node = meta.get_inode(branch, target)?.ok_or(FsError::NotFound)?;
                let is_last = idx + 1 == components.len();
                if node.kind == NodeKind::Symlink && (!is_last || follow_last_symlink) {
                    let sym = node
                        .symlink_target
                        .ok_or(FsError::CorruptionDetected("symlink missing target".into()))?;
                    depth += 1;
                    let rest = if is_last {
                        String::new()
                    } else {
                        components[idx + 1..].join("/")
                    };
                    if sym.starts_with('/') {
                        // Absolute symlink inside namespace is resolved relative to namespace root
                        // ONLY if it doesn't attempt root escape via leading ..; still validate!
                        cur_path = if rest.is_empty() {
                            sym
                        } else {
                            format!("{}/{}", sym, rest)
                        };
                    } else {
                        // Relative symlink resolved step-by-step from `stack`
                        let sym_parts: Vec<&str> = sym
                            .split('/')
                            .filter(|c| !c.is_empty() && *c != ".")
                            .collect();
                        let mut temp_stack = stack.clone();
                        for sc in sym_parts {
                            if sc == ".." {
                                if temp_stack.len() <= 1 {
                                    return Err(FsError::NamespaceEscape(format!(
                                        "symlink target {:?} escapes namespace root",
                                        sym
                                    )));
                                }
                                temp_stack.pop();
                            } else {
                                let p = *temp_stack.last().unwrap();
                                let t = meta
                                    .lookup_dentry(branch, p, sc)?
                                    .ok_or(FsError::NotFound)?;
                                temp_stack.push(t);
                            }
                        }
                        if is_last {
                            return Ok(*temp_stack.last().unwrap());
                        }
                        // Continue remaining components from resolved symlink target
                        let mut cur = *temp_stack.last().unwrap();
                        stack = temp_stack;
                        for rem in &components[idx + 1..] {
                            if *rem == ".." {
                                if stack.len() <= 1 {
                                    return Err(FsError::NamespaceEscape(format!(
                                        "path {:?} escapes namespace root",
                                        path
                                    )));
                                }
                                stack.pop();
                                cur = *stack.last().unwrap();
                            } else {
                                let t = meta
                                    .lookup_dentry(branch, cur, rem)?
                                    .ok_or(FsError::NotFound)?;
                                let n = meta.get_inode(branch, t)?.ok_or(FsError::NotFound)?;
                                if n.kind == NodeKind::Symlink {
                                    // Fall back to full rewrite only when chained
                                    return Err(FsError::InvalidArgument(
                                        "nested relative symlink chain too deep".into(),
                                    ));
                                }
                                stack.push(t);
                                cur = t;
                            }
                        }
                        return Ok(cur);
                    }
                    continue 'restart;
                }
                stack.push(target);
            }
            return Ok(*stack.last().unwrap());
        }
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
