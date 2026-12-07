use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use fs_core::{FsError, FsResult};

use crate::format::{
    GitDependencyKind, GitDiagnostic, GitWorkspaceReport, PfsEntry, PfsEntryKind,
};

const LFS_POINTER_PREFIX: &[u8] = b"version https://git-lfs.github.com/spec/v1";
const MAX_LFS_PROBE_BYTES: u64 = 64 * 1024;

/// Inspects an iterator of `(relative_path, kind, optional_bytes)` entries for Git repositories
/// and external Git dependencies (`WorktreePointer`, `AlternatesFile`, `LfsPointer`,
/// `LfsFilterAttribute`, `ExternalSubmodule`).
pub fn inspect_git_entries<'a, I>(entries: I) -> GitWorkspaceReport
where
    I: IntoIterator<Item = (&'a str, PfsEntryKind, Option<&'a [u8]>)>,
{
    let collected: Vec<(&'a str, PfsEntryKind, Option<&'a [u8]>)> = entries.into_iter().collect();

    let mut repo_set: BTreeSet<String> = BTreeSet::new();
    for &(raw_path, _kind, _) in &collected {
        let path = normalize_rel_path(raw_path);
        if let Some(root) = extract_git_repo_root(path) {
            repo_set.insert(root);
        }
    }

    let repositories: Vec<String> = repo_set.into_iter().collect();
    let mut diagnostics: Vec<GitDiagnostic> = Vec::new();

    for &(raw_path, kind, bytes_opt) in &collected {
        let path = normalize_rel_path(raw_path);
        if path.is_empty() {
            continue;
        }
        let repo_root = owning_repo_root(path, &repositories);
        let file_name = path.rsplit('/').next().unwrap_or(path);

        if kind == PfsEntryKind::File && (path == ".git" || path.ends_with("/.git")) {
            if let Some(bytes) = bytes_opt {
                let text = String::from_utf8_lossy(bytes);
                if let Some(gitdir_line) = text
                    .lines()
                    .map(str::trim)
                    .find(|l| l.to_ascii_lowercase().starts_with("gitdir:"))
                {
                    diagnostics.push(GitDiagnostic {
                        repo_root,
                        path: path.to_string(),
                        kind: GitDependencyKind::WorktreePointer,
                        detail: format!("external worktree/gitdir pointer: {gitdir_line}"),
                    });
                    continue;
                }
            }
        }

        if kind == PfsEntryKind::File
            && (path == ".git/commondir" || path.ends_with("/.git/commondir"))
        {
            let target = bytes_opt
                .map(|b| String::from_utf8_lossy(b).trim().to_string())
                .unwrap_or_default();
            diagnostics.push(GitDiagnostic {
                repo_root,
                path: path.to_string(),
                kind: GitDependencyKind::WorktreePointer,
                detail: if target.is_empty() {
                    "git worktree commondir file present".to_string()
                } else {
                    format!("git worktree commondir points to {target:?}")
                },
            });
            continue;
        }

        if kind == PfsEntryKind::File
            && (path == ".git/objects/info/alternates"
                || path.ends_with("/.git/objects/info/alternates"))
        {
            if let Some(bytes) = bytes_opt {
                if bytes.iter().any(|b| !b.is_ascii_whitespace()) {
                    let preview = String::from_utf8_lossy(bytes).trim().to_string();
                    diagnostics.push(GitDiagnostic {
                        repo_root,
                        path: path.to_string(),
                        kind: GitDependencyKind::AlternatesFile,
                        detail: format!("non-empty alternates object store reference: {preview}"),
                    });
                }
            }
            continue;
        }

        if kind == PfsEntryKind::File && !is_inside_git_dir(path) {
            if file_name == ".gitattributes" {
                if let Some(bytes) = bytes_opt {
                    let text = String::from_utf8_lossy(bytes);
                    for line in text.lines() {
                        let trimmed = line.trim();
                        if trimmed.is_empty() || trimmed.starts_with('#') {
                            continue;
                        }
                        if trimmed.split_whitespace().any(|tok| tok == "filter=lfs") {
                            diagnostics.push(GitDiagnostic {
                                repo_root: repo_root.clone(),
                                path: path.to_string(),
                                kind: GitDependencyKind::LfsFilterAttribute,
                                detail: format!("Git LFS filter attribute rule: {trimmed}"),
                            });
                            break;
                        }
                    }
                }
                continue;
            }

            if file_name == ".gitmodules" {
                if let Some(bytes) = bytes_opt {
                    let text = String::from_utf8_lossy(bytes);
                    let mut current_section = String::new();
                    for line in text.lines() {
                        let trimmed = line.trim();
                        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
                            continue;
                        }
                        if trimmed.starts_with('[') && trimmed.ends_with(']') {
                            current_section = trimmed.to_string();
                            continue;
                        }
                        if let Some((key, val)) = trimmed.split_once('=') {
                            if key.trim().eq_ignore_ascii_case("url") {
                                let url = val.trim().trim_matches('"').trim_matches('\'');
                                if is_external_submodule_url(url) {
                                    let scope = if current_section.is_empty() {
                                        "submodule".to_string()
                                    } else {
                                        current_section.clone()
                                    };
                                    diagnostics.push(GitDiagnostic {
                                        repo_root: repo_root.clone(),
                                        path: path.to_string(),
                                        kind: GitDependencyKind::ExternalSubmodule,
                                        detail: format!(
                                            "{scope} uses external local/relative URL {url:?}"
                                        ),
                                    });
                                }
                            }
                        }
                    }
                }
                continue;
            }

            if let Some(bytes) = bytes_opt {
                if bytes.starts_with(LFS_POINTER_PREFIX) {
                    diagnostics.push(GitDiagnostic {
                        repo_root,
                        path: path.to_string(),
                        kind: GitDependencyKind::LfsPointer,
                        detail: "file is a Git LFS pointer stub".to_string(),
                    });
                }
            }
        }
    }

    diagnostics.sort_by(|a, b| {
        a.repo_root
            .cmp(&b.repo_root)
            .then_with(|| a.path.cmp(&b.path))
            .then_with(|| a.detail.cmp(&b.detail))
    });

    GitWorkspaceReport {
        repositories,
        diagnostics,
    }
}

/// Inspects a `PfsEntry` slice by lazily reading contents via `read_bytes` for relevant files.
pub fn inspect_git_tree(
    entries: &[PfsEntry],
    read_bytes: impl Fn(&PfsEntry) -> FsResult<Vec<u8>>,
) -> FsResult<GitWorkspaceReport> {
    let mut buffers: Vec<(&str, PfsEntryKind, Option<Vec<u8>>)> = Vec::with_capacity(entries.len());
    for entry in entries {
        let path = normalize_rel_path(&entry.path);
        let needs_read = entry.kind == PfsEntryKind::File
            && (is_git_config_or_pointer_file(path)
                || (!is_inside_git_dir(path) && entry.size <= MAX_LFS_PROBE_BYTES));
        let bytes = if needs_read {
            Some(read_bytes(entry)?)
        } else {
            None
        };
        buffers.push((entry.path.as_str(), entry.kind, bytes));
    }

    Ok(inspect_git_entries(
        buffers
            .iter()
            .map(|(p, k, b)| (*p, *k, b.as_deref())),
    ))
}

/// Inspects a host filesystem directory tree for Git repositories and external Git dependencies.
pub fn inspect_git_host_dir(root: &Path) -> FsResult<GitWorkspaceReport> {
    if !root.exists() {
        return Err(FsError::NotFound);
    }
    let mut collected: Vec<(String, PfsEntryKind, Option<Vec<u8>>)> = Vec::new();
    walk_host_dir(root, root, &mut collected)?;

    Ok(inspect_git_entries(
        collected
            .iter()
            .map(|(p, k, b)| (p.as_str(), *k, b.as_deref())),
    ))
}

/// Enforces `strict_git` policy by failing closed with `FsError::PortabilityViolation`
/// whenever external Git dependencies are detected and `strict_git` is enabled.
pub fn enforce_git_policy(report: &GitWorkspaceReport, strict_git: bool) -> FsResult<()> {
    if strict_git && report.has_external_dependencies() {
        let summary = report
            .diagnostics
            .iter()
            .take(5)
            .map(|d| format!("{:?}({} in {}): {}", d.kind, d.path, d.repo_root, d.detail))
            .collect::<Vec<_>>()
            .join("; ");
        let suffix = if report.diagnostics.len() > 5 {
            format!(" (+{} more)", report.diagnostics.len() - 5)
        } else {
            String::new()
        };
        return Err(FsError::PortabilityViolation(format!(
            "strict_git rejected {} external git dependency diagnostic(s): {}{}",
            report.diagnostics.len(),
            summary,
            suffix
        )));
    }
    Ok(())
}

fn walk_host_dir(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PfsEntryKind, Option<Vec<u8>>)>,
) -> FsResult<()> {
    let mut children: Vec<_> = fs::read_dir(dir)
        .map_err(|e| FsError::Io(e.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| FsError::Io(e.to_string()))?;
    children.sort_by_key(|e| e.file_name());

    for entry in children {
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).map_err(|e| FsError::Io(e.to_string()))?;
        let rel = path
            .strip_prefix(root)
            .map_err(|e| FsError::Io(e.to_string()))?
            .to_string_lossy()
            .replace('\\', "/");

        if meta.file_type().is_symlink() {
            out.push((rel, PfsEntryKind::Symlink, None));
        } else if meta.is_dir() {
            out.push((rel, PfsEntryKind::Dir, None));
            walk_host_dir(root, &path, out)?;
        } else if meta.is_file() {
            let needs_read = is_git_config_or_pointer_file(&rel)
                || (!is_inside_git_dir(&rel) && meta.len() <= MAX_LFS_PROBE_BYTES);
            let bytes = if needs_read {
                Some(fs::read(&path).map_err(|e| FsError::Io(e.to_string()))?)
            } else {
                None
            };
            out.push((rel, PfsEntryKind::File, bytes));
        }
    }
    Ok(())
}

fn normalize_rel_path(path: &str) -> &str {
    let mut s = path.trim_start_matches('/');
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    s
}

fn extract_git_repo_root(path: &str) -> Option<String> {
    let segs: Vec<&str> = path.split('/').collect();
    for (idx, &seg) in segs.iter().enumerate() {
        if seg == ".git" {
            return Some(if idx == 0 {
                ".".to_string()
            } else {
                segs[..idx].join("/")
            });
        }
    }
    None
}

fn is_inside_git_dir(path: &str) -> bool {
    path.starts_with(".git/") || path.contains("/.git/")
}

fn is_git_config_or_pointer_file(path: &str) -> bool {
    let file_name = path.rsplit('/').next().unwrap_or(path);
    path == ".git"
        || path.ends_with("/.git")
        || path == ".git/commondir"
        || path.ends_with("/.git/commondir")
        || path == ".git/objects/info/alternates"
        || path.ends_with("/.git/objects/info/alternates")
        || (!is_inside_git_dir(path)
            && (file_name == ".gitattributes" || file_name == ".gitmodules"))
}

fn owning_repo_root(path: &str, repositories: &[String]) -> String {
    if let Some(root) = extract_git_repo_root(path) {
        return root;
    }
    let mut best: Option<&str> = None;
    for repo in repositories {
        let matches = if repo == "." {
            true
        } else {
            path == repo.as_str()
                || path
                    .strip_prefix(repo.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        };
        if matches {
            let better = match best {
                None => true,
                Some(".") => repo != ".",
                Some(prev) => repo != "." && repo.len() > prev.len(),
            };
            if better {
                best = Some(repo.as_str());
            }
        }
    }
    best.unwrap_or(".").to_string()
}

fn is_external_submodule_url(url: &str) -> bool {
    if url == ".." || url.starts_with("../") || url.starts_with("..\\") {
        return true;
    }
    if url.starts_with('/') || url.starts_with("\\\\") {
        return true;
    }
    if url.to_ascii_lowercase().starts_with("file://") {
        return true;
    }
    let bytes = url.as_bytes();
    if bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'/' || bytes[2] == b'\\')
    {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_contained_multi_git_workspace_reports_zero_diagnostics() {
        let entries: Vec<(&str, PfsEntryKind, Option<&[u8]>)> = vec![
            (".git", PfsEntryKind::Dir, None),
            (".git/HEAD", PfsEntryKind::File, Some(b"ref: refs/heads/main\n")),
            (
                ".git/objects/info/alternates",
                PfsEntryKind::File,
                Some(b"   \n"),
            ),
            (
                ".gitattributes",
                PfsEntryKind::File,
                Some(b"*.rs text eol=lf\n"),
            ),
            (
                ".gitmodules",
                PfsEntryKind::File,
                Some(b"[submodule \"vendor\"]\n\tpath = vendor\n\turl = https://example.com/vendor.git\n"),
            ),
            ("src/main.rs", PfsEntryKind::File, Some(b"fn main() {}\n")),
            ("packages/sub/.git", PfsEntryKind::Dir, None),
            (
                "packages/sub/.git/HEAD",
                PfsEntryKind::File,
                Some(b"ref: refs/heads/dev\n"),
            ),
            ("packages/sub/lib.rs", PfsEntryKind::File, Some(b"pub fn ok() {}\n")),
        ];

        let report = inspect_git_entries(entries);
        assert_eq!(report.repositories, vec![".", "packages/sub"]);
        assert!(!report.has_external_dependencies());
        assert!(report.diagnostics.is_empty());
        enforce_git_policy(&report, true).unwrap();
    }

    #[test]
    fn detects_all_external_git_dependencies_and_enforces_strict_policy() {
        let entries: Vec<(&str, PfsEntryKind, Option<&[u8]>)> = vec![
            ("wt/.git", PfsEntryKind::File, Some(b"gitdir: /host/main/.git/worktrees/wt\n")),
            ("wt/.git/commondir", PfsEntryKind::File, Some(b"../..\n")),
            ("alt/.git", PfsEntryKind::Dir, None),
            (
                "alt/.git/objects/info/alternates",
                PfsEntryKind::File,
                Some(b"/shared/objects\n"),
            ),
            ("lfs/.git", PfsEntryKind::Dir, None),
            (
                "lfs/.gitattributes",
                PfsEntryKind::File,
                Some(b"*.bin filter=lfs diff=lfs merge=lfs -text\n"),
            ),
            (
                "lfs/assets/model.bin",
                PfsEntryKind::File,
                Some(b"version https://git-lfs.github.com/spec/v1\noid sha256:abc\nsize 42\n"),
            ),
            ("sub/.git", PfsEntryKind::Dir, None),
            (
                "sub/.gitmodules",
                PfsEntryKind::File,
                Some(b"[submodule \"ext\"]\n\tpath = ext\n\turl = ../external-repo\n"),
            ),
        ];

        let report = inspect_git_entries(entries);
        assert_eq!(report.repositories, vec!["alt", "lfs", "sub", "wt"]);
        assert!(report.has_external_dependencies());

        let kinds: std::collections::HashSet<GitDependencyKind> =
            report.diagnostics.iter().map(|d| d.kind).collect();
        assert!(kinds.contains(&GitDependencyKind::WorktreePointer));
        assert!(kinds.contains(&GitDependencyKind::AlternatesFile));
        assert!(kinds.contains(&GitDependencyKind::LfsFilterAttribute));
        assert!(kinds.contains(&GitDependencyKind::LfsPointer));
        assert!(kinds.contains(&GitDependencyKind::ExternalSubmodule));

        // Check repo_root attribution for LFS pointer inside lfs/
        assert!(report.diagnostics.iter().any(|d| {
            d.kind == GitDependencyKind::LfsPointer
                && d.repo_root == "lfs"
                && d.path == "lfs/assets/model.bin"
        }));

        // Permissive mode succeeds; strict_git mode fails closed.
        enforce_git_policy(&report, false).unwrap();
        let err = enforce_git_policy(&report, true).unwrap_err();
        assert!(matches!(err, FsError::PortabilityViolation(_)));
    }

    #[test]
    fn inspect_git_host_dir_and_tree_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join(".git/objects/info")).unwrap();
        fs::write(dir.path().join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
        fs::write(
            dir.path().join(".git/objects/info/alternates"),
            b"/other/repo/.git/objects\n",
        )
        .unwrap();
        fs::write(
            dir.path().join("big.bin"),
            b"version https://git-lfs.github.com/spec/v1\noid sha256:123\nsize 10\n",
        )
        .unwrap();

        let host_report = inspect_git_host_dir(dir.path()).unwrap();
        assert_eq!(host_report.repositories, vec!["."]);
        assert_eq!(host_report.diagnostics.len(), 2);
        assert!(host_report
            .diagnostics
            .iter()
            .any(|d| d.kind == GitDependencyKind::AlternatesFile));
        assert!(host_report
            .diagnostics
            .iter()
            .any(|d| d.kind == GitDependencyKind::LfsPointer));

        let pfs_entries = vec![
            PfsEntry {
                nlink: 1,
                canonical_inode_id: None,
                xattrs: std::collections::BTreeMap::new(),
                path: ".git".into(),
                kind: PfsEntryKind::Dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                size: 0,
                atime_ns: 0,
                mtime_ns: 0,
                ctime_ns: 0,
                extents: Vec::new(),
                symlink_target: None,
            },
            PfsEntry {
                nlink: 1,
                canonical_inode_id: None,
                xattrs: std::collections::BTreeMap::new(),
                path: ".gitmodules".into(),
                kind: PfsEntryKind::File,
                mode: 0o644,
                uid: 0,
                gid: 0,
                size: 40,
                atime_ns: 0,
                mtime_ns: 0,
                ctime_ns: 0,
                extents: Vec::new(),
                symlink_target: None,
            },
        ];
        let tree_report = inspect_git_tree(&pfs_entries, |entry| {
            if entry.path == ".gitmodules" {
                Ok(b"[submodule \"a\"]\n\turl = file:///tmp/a.git\n".to_vec())
            } else {
                Ok(Vec::new())
            }
        })
        .unwrap();
        assert_eq!(tree_report.repositories, vec!["."]);
        assert_eq!(tree_report.diagnostics.len(), 1);
        assert_eq!(
            tree_report.diagnostics[0].kind,
            GitDependencyKind::ExternalSubmodule
        );
    }
}
