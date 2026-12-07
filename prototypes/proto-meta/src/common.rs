use proto_common::{
    BranchEpoch, FsError, FsResult, InodeId, InodeMeta, MetaOp, MetadataEngine, MutationPlan,
    NodeKind, Predicate, ReadCheck,
};
use std::collections::{BTreeMap, BTreeSet};

/// Computes whether `ancestor` is an ancestor of `descendant` by walking parent pointers
/// using a reverse-parent lookup closure, preventing cycles in `rename`.
pub fn check_is_ancestor_via_scan<F>(
    ancestor: InodeId,
    descendant: InodeId,
    mut find_parent: F,
) -> FsResult<bool>
where
    F: FnMut(InodeId) -> FsResult<Option<InodeId>>,
{
    if ancestor == descendant {
        return Ok(true);
    }
    let mut cur = descendant;
    let mut visited = BTreeSet::new();
    while visited.insert(cur) {
        match find_parent(cur)? {
            Some(p) if p == ancestor => return Ok(true),
            Some(p) if p == InodeId(1) || p == cur => return Ok(false),
            Some(p) => cur = p,
            None => return Ok(false),
        }
    }
    Ok(false)
}

/// Validates read checks and predicates against an engine's read view before committing.
pub fn validate_plan_against_view<E: MetadataEngine + ?Sized>(
    engine: &E,
    plan: &MutationPlan,
) -> Result<(), FsError> {
    let branch = plan.branch_id;
    let cur_epoch = engine.current_epoch(branch)?;
    if cur_epoch != plan.expected_epoch {
        return Err(FsError::StaleEpoch);
    }

    for ReadCheck {
        inode_id,
        expected_content_rev,
        expected_attr_rev,
    } in &plan.read_checks
    {
        if let Some(id) = inode_id {
            let meta = engine.get_inode(branch, *id)?;
            let Some(m) = meta else {
                return Err(FsError::Conflict(format!("inode {id} missing")));
            };
            if let Some(er) = expected_content_rev {
                if m.content_rev != *er {
                    return Err(FsError::Conflict(format!(
                        "inode {id} content_rev changed: {} != {er}",
                        m.content_rev
                    )));
                }
            }
            if let Some(ar) = expected_attr_rev {
                if m.attr_rev != *ar {
                    return Err(FsError::Conflict(format!(
                        "inode {id} attr_rev changed: {} != {ar}",
                        m.attr_rev
                    )));
                }
            }
        }
    }

    for pred in &plan.predicates {
        match pred {
            Predicate::NotExists { parent, name } => {
                if engine.lookup_dentry(branch, *parent, name)?.is_some() {
                    return Err(FsError::AlreadyExists);
                }
            }
            Predicate::DirEmpty { dir } => {
                if !engine.is_dir_empty(branch, *dir)? {
                    return Err(FsError::NotEmpty);
                }
            }
            Predicate::NotAncestor {
                ancestor,
                descendant,
            } => {
                if engine.is_ancestor(branch, *ancestor, *descendant)? {
                    return Err(FsError::RenameCycle);
                }
            }
            Predicate::InodeExists { id, expected_rev } => {
                let meta = engine
                    .get_inode(branch, *id)?
                    .ok_or(FsError::NotFound)?;
                if let Some(rev) = expected_rev {
                    if meta.content_rev != *rev {
                        return Err(FsError::Conflict(format!(
                            "inode {id} expected rev {rev}, found {}",
                            meta.content_rev
                        )));
                    }
                }
            }
            Predicate::DentryPointsTo {
                parent,
                name,
                expected,
            } => match engine.lookup_dentry(branch, *parent, name)? {
                Some(actual) if actual == *expected => {}
                _ => {
                    return Err(FsError::Conflict(format!(
                        "dentry ({parent}, {name}) no longer points to {expected}"
                    )))
                }
            },
        }
    }

    // Also inspect Rename ops directly for ancestor-cycle safety if predicate wasn't supplied.
    for op in &plan.ops {
        if let MetaOp::Rename {
            src_parent,
            src_name,
            dst_parent,
            ..
        } = op
        {
            if let Some(src_id) = engine.lookup_dentry(branch, *src_parent, src_name)? {
                if let Some(meta) = engine.get_inode(branch, src_id)? {
                    if meta.kind == NodeKind::Dir && engine.is_ancestor(branch, src_id, *dst_parent)? {
                        return Err(FsError::RenameCycle);
                    }
                }
            }
        }
    }

    Ok(())
}

/// Simple key-encoding helpers used across KV-backed prototypes.
pub fn encode_u64_be(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

pub fn make_root_inode() -> InodeMeta {
    InodeMeta::new_dir(InodeId(1), proto_common::InodeGen(1), 0o755)
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct BranchRecord {
    pub head_rev: u64,
    pub epoch: BranchEpoch,
    pub base_snapshot: Option<u64>,
}

/// Helper to merge sorted dentry pages from an overlay map of name -> Option<InodeId>.
pub fn paginate_dentries(
    merged: BTreeMap<String, Option<InodeId>>,
    cookie: Option<&proto_common::ReaddirCookie>,
    limit: usize,
) -> proto_common::ReaddirPage {
    let mut entries = Vec::new();
    let start_after = cookie.map(|c| c.0.as_str());
    let mut has_more = false;
    for (name, target) in merged {
        if let Some(after) = start_after {
            if name.as_str() <= after {
                continue;
            }
        }
        if let Some(inode_id) = target {
            if entries.len() < limit {
                entries.push(proto_common::Dentry { name, inode_id });
            } else {
                has_more = true;
                break;
            }
        }
    }
    let next_cookie = if has_more {
        entries.last().map(|e| proto_common::ReaddirCookie(e.name.clone()))
    } else {
        None
    };
    proto_common::ReaddirPage {
        entries,
        next_cookie,
    }
}
