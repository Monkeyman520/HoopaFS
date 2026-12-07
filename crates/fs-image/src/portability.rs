use std::collections::{HashMap, HashSet};

use fs_core::{FsError, FsResult, PortabilityProfile};
use serde::{Deserialize, Serialize};

use crate::format::{PfsEntry, PfsEntryKind, PortabilityDiagnostic, PortabilityViolationKind};

const WINDOWS_RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Host platform semantics used to evaluate `PortabilityProfile` compatibility (`INV-018`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TargetHostPlatform {
    Linux,
    MacOsApfs,
    WindowsNtfs,
    PortableAll,
}

impl TargetHostPlatform {
    /// Returns the `TargetHostPlatform` corresponding to the current compile-time host OS.
    pub fn current() -> Self {
        #[cfg(target_os = "windows")]
        {
            Self::WindowsNtfs
        }
        #[cfg(target_os = "macos")]
        {
            Self::MacOsApfs
        }
        #[cfg(not(any(target_os = "windows", target_os = "macos")))]
        {
            Self::Linux
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::MacOsApfs => "macos_apfs",
            Self::WindowsNtfs => "windows_ntfs",
            Self::PortableAll => "portable_all",
        }
    }
}

/// Probes whether the current host OS process can create filesystem symlinks.
pub fn host_symlinks_supported() -> bool {
    #[cfg(unix)]
    {
        true
    }
    #[cfg(windows)]
    {
        use std::sync::atomic::{AtomicU64, Ordering};
        static PROBE_SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
        let probe_dir = std::env::temp_dir().join(format!(
            "hoopafs-symlink-probe-{}-{}-{}",
            std::process::id(),
            fs_core::now_unix_ns(),
            seq
        ));
        if std::fs::create_dir_all(&probe_dir).is_err() {
            return false;
        }
        let target = probe_dir.join("target.txt");
        let link = probe_dir.join("link.txt");
        let ok = std::fs::write(&target, b"probe").is_ok()
            && std::os::windows::fs::symlink_file(&target, &link).is_ok();
        let _ = std::fs::remove_dir_all(&probe_dir);
        ok
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

/// Returns a deterministic canonical NFD-folded key for cross-platform sibling collision checks.
///
/// Decomposes Hangul syllables (`U+AC00..=U+D7A3`) and common precomposed Latin characters
/// (Latin-1 Supplement, Latin Extended-A, and common Latin Extended-B) and orders canonical
/// combining marks (`U+0300..=U+036F`) by Unicode Canonical Combining Class so NFC and NFD
/// representations produce identical folded keys.
pub fn canonical_fold_key(s: &str, case_insensitive: bool) -> String {
    let mut decomposed = Vec::with_capacity(s.len());
    for ch in s.chars() {
        decompose_char(ch, &mut decomposed);
    }

    let mut cased = Vec::with_capacity(decomposed.len());
    if case_insensitive {
        for ch in decomposed {
            for lc in ch.to_lowercase() {
                cased.push(lc);
            }
        }
    } else {
        cased = decomposed;
    }

    // Reorder contiguous combining mark runs by Unicode Canonical Combining Class (stable sort).
    let mut i = 0;
    while i < cased.len() {
        if combining_class(cased[i]) > 0 {
            let start = i;
            while i < cased.len() && combining_class(cased[i]) > 0 {
                i += 1;
            }
            cased[start..i].sort_by_key(|&c| combining_class(c));
        } else {
            i += 1;
        }
    }

    cased.into_iter().collect()
}

fn combining_class(ch: char) -> u8 {
    let cp = ch as u32;
    match cp {
        0x0300..=0x0314 => 230,
        0x0315 => 232,
        0x0316..=0x0319 => 220,
        0x031A => 232,
        0x031B => 216,
        0x031C..=0x0320 => 220,
        0x0321..=0x0322 => 202,
        0x0323..=0x0326 => 220,
        0x0327..=0x0328 => 202,
        0x0329..=0x0333 => 220,
        0x0334..=0x0338 => 1,
        0x0339..=0x033C => 220,
        0x033D..=0x0344 => 230,
        0x0345 => 240,
        0x0346 => 230,
        0x0347..=0x0349 => 220,
        0x034A..=0x034C => 230,
        0x034D..=0x034E => 220,
        0x0350..=0x0352 => 230,
        0x0353..=0x0356 => 220,
        0x0357 => 230,
        0x0358 => 232,
        0x0359..=0x035A => 220,
        0x035B => 230,
        0x035C => 233,
        0x035D..=0x035E => 234,
        0x035F => 233,
        0x0360..=0x0361 => 234,
        0x0362 => 233,
        0x0363..=0x036F => 230,
        _ => 0,
    }
}

fn decompose_char(ch: char, out: &mut Vec<char>) {
    let cp = ch as u32;
    // Hangul Syllables U+AC00..=U+D7A3 algorithmic NFD decomposition.
    if (0xAC00..=0xD7A3).contains(&cp) {
        let s_index = cp - 0xAC00;
        let l_part = 0x1100 + (s_index / 588);
        let v_part = 0x1161 + ((s_index % 588) / 28);
        let t_index = s_index % 28;
        out.push(char::from_u32(l_part).unwrap());
        out.push(char::from_u32(v_part).unwrap());
        if t_index > 0 {
            out.push(char::from_u32(0x11A7 + t_index).unwrap());
        }
        return;
    }

    if let Some((base, mark)) = latin_pair_decomposition(ch) {
        decompose_char(base, out);
        out.push(mark);
        return;
    }

    out.push(ch);
}

fn latin_pair_decomposition(ch: char) -> Option<(char, char)> {
    Some(match ch {
        // Latin-1 Supplement (U+00C0..=U+00FF)
        '\u{00C0}' => ('A', '\u{0300}'),
        '\u{00C1}' => ('A', '\u{0301}'),
        '\u{00C2}' => ('A', '\u{0302}'),
        '\u{00C3}' => ('A', '\u{0303}'),
        '\u{00C4}' => ('A', '\u{0308}'),
        '\u{00C5}' => ('A', '\u{030A}'),
        '\u{00C7}' => ('C', '\u{0327}'),
        '\u{00C8}' => ('E', '\u{0300}'),
        '\u{00C9}' => ('E', '\u{0301}'),
        '\u{00CA}' => ('E', '\u{0302}'),
        '\u{00CB}' => ('E', '\u{0308}'),
        '\u{00CC}' => ('I', '\u{0300}'),
        '\u{00CD}' => ('I', '\u{0301}'),
        '\u{00CE}' => ('I', '\u{0302}'),
        '\u{00CF}' => ('I', '\u{0308}'),
        '\u{00D1}' => ('N', '\u{0303}'),
        '\u{00D2}' => ('O', '\u{0300}'),
        '\u{00D3}' => ('O', '\u{0301}'),
        '\u{00D4}' => ('O', '\u{0302}'),
        '\u{00D5}' => ('O', '\u{0303}'),
        '\u{00D6}' => ('O', '\u{0308}'),
        '\u{00D9}' => ('U', '\u{0300}'),
        '\u{00DA}' => ('U', '\u{0301}'),
        '\u{00DB}' => ('U', '\u{0302}'),
        '\u{00DC}' => ('U', '\u{0308}'),
        '\u{00DD}' => ('Y', '\u{0301}'),
        '\u{00E0}' => ('a', '\u{0300}'),
        '\u{00E1}' => ('a', '\u{0301}'),
        '\u{00E2}' => ('a', '\u{0302}'),
        '\u{00E3}' => ('a', '\u{0303}'),
        '\u{00E4}' => ('a', '\u{0308}'),
        '\u{00E5}' => ('a', '\u{030A}'),
        '\u{00E7}' => ('c', '\u{0327}'),
        '\u{00E8}' => ('e', '\u{0300}'),
        '\u{00E9}' => ('e', '\u{0301}'),
        '\u{00EA}' => ('e', '\u{0302}'),
        '\u{00EB}' => ('e', '\u{0308}'),
        '\u{00EC}' => ('i', '\u{0300}'),
        '\u{00ED}' => ('i', '\u{0301}'),
        '\u{00EE}' => ('i', '\u{0302}'),
        '\u{00EF}' => ('i', '\u{0308}'),
        '\u{00F1}' => ('n', '\u{0303}'),
        '\u{00F2}' => ('o', '\u{0300}'),
        '\u{00F3}' => ('o', '\u{0301}'),
        '\u{00F4}' => ('o', '\u{0302}'),
        '\u{00F5}' => ('o', '\u{0303}'),
        '\u{00F6}' => ('o', '\u{0308}'),
        '\u{00F9}' => ('u', '\u{0300}'),
        '\u{00FA}' => ('u', '\u{0301}'),
        '\u{00FB}' => ('u', '\u{0302}'),
        '\u{00FC}' => ('u', '\u{0308}'),
        '\u{00FD}' => ('y', '\u{0301}'),
        '\u{00FF}' => ('y', '\u{0308}'),

        // Latin Extended-A (U+0100..=U+017F)
        '\u{0100}' => ('A', '\u{0304}'),
        '\u{0101}' => ('a', '\u{0304}'),
        '\u{0102}' => ('A', '\u{0306}'),
        '\u{0103}' => ('a', '\u{0306}'),
        '\u{0104}' => ('A', '\u{0328}'),
        '\u{0105}' => ('a', '\u{0328}'),
        '\u{0106}' => ('C', '\u{0301}'),
        '\u{0107}' => ('c', '\u{0301}'),
        '\u{0108}' => ('C', '\u{0302}'),
        '\u{0109}' => ('c', '\u{0302}'),
        '\u{010A}' => ('C', '\u{0307}'),
        '\u{010B}' => ('c', '\u{0307}'),
        '\u{010C}' => ('C', '\u{030C}'),
        '\u{010D}' => ('c', '\u{030C}'),
        '\u{010E}' => ('D', '\u{030C}'),
        '\u{010F}' => ('d', '\u{030C}'),
        '\u{0112}' => ('E', '\u{0304}'),
        '\u{0113}' => ('e', '\u{0304}'),
        '\u{0114}' => ('E', '\u{0306}'),
        '\u{0115}' => ('e', '\u{0306}'),
        '\u{0116}' => ('E', '\u{0307}'),
        '\u{0117}' => ('e', '\u{0307}'),
        '\u{0118}' => ('E', '\u{0328}'),
        '\u{0119}' => ('e', '\u{0328}'),
        '\u{011A}' => ('E', '\u{030C}'),
        '\u{011B}' => ('e', '\u{030C}'),
        '\u{011C}' => ('G', '\u{0302}'),
        '\u{011D}' => ('g', '\u{0302}'),
        '\u{011E}' => ('G', '\u{0306}'),
        '\u{011F}' => ('g', '\u{0306}'),
        '\u{0120}' => ('G', '\u{0307}'),
        '\u{0121}' => ('g', '\u{0307}'),
        '\u{0122}' => ('G', '\u{0327}'),
        '\u{0123}' => ('g', '\u{0327}'),
        '\u{0124}' => ('H', '\u{0302}'),
        '\u{0125}' => ('h', '\u{0302}'),
        '\u{0128}' => ('I', '\u{0303}'),
        '\u{0129}' => ('i', '\u{0303}'),
        '\u{012A}' => ('I', '\u{0304}'),
        '\u{012B}' => ('i', '\u{0304}'),
        '\u{012C}' => ('I', '\u{0306}'),
        '\u{012D}' => ('i', '\u{0306}'),
        '\u{012E}' => ('I', '\u{0328}'),
        '\u{012F}' => ('i', '\u{0328}'),
        '\u{0130}' => ('I', '\u{0307}'),
        '\u{0134}' => ('J', '\u{0302}'),
        '\u{0135}' => ('j', '\u{0302}'),
        '\u{0136}' => ('K', '\u{0327}'),
        '\u{0137}' => ('k', '\u{0327}'),
        '\u{0139}' => ('L', '\u{0301}'),
        '\u{013A}' => ('l', '\u{0301}'),
        '\u{013B}' => ('L', '\u{0327}'),
        '\u{013C}' => ('l', '\u{0327}'),
        '\u{013D}' => ('L', '\u{030C}'),
        '\u{013E}' => ('l', '\u{030C}'),
        '\u{0143}' => ('N', '\u{0301}'),
        '\u{0144}' => ('n', '\u{0301}'),
        '\u{0145}' => ('N', '\u{0327}'),
        '\u{0146}' => ('n', '\u{0327}'),
        '\u{0147}' => ('N', '\u{030C}'),
        '\u{0148}' => ('n', '\u{030C}'),
        '\u{014C}' => ('O', '\u{0304}'),
        '\u{014D}' => ('o', '\u{0304}'),
        '\u{014E}' => ('O', '\u{0306}'),
        '\u{014F}' => ('o', '\u{0306}'),
        '\u{0150}' => ('O', '\u{030B}'),
        '\u{0151}' => ('o', '\u{030B}'),
        '\u{0154}' => ('R', '\u{0301}'),
        '\u{0155}' => ('r', '\u{0301}'),
        '\u{0156}' => ('R', '\u{0327}'),
        '\u{0157}' => ('r', '\u{0327}'),
        '\u{0158}' => ('R', '\u{030C}'),
        '\u{0159}' => ('r', '\u{030C}'),
        '\u{015A}' => ('S', '\u{0301}'),
        '\u{015B}' => ('s', '\u{0301}'),
        '\u{015C}' => ('S', '\u{0302}'),
        '\u{015D}' => ('s', '\u{0302}'),
        '\u{015E}' => ('S', '\u{0327}'),
        '\u{015F}' => ('s', '\u{0327}'),
        '\u{0160}' => ('S', '\u{030C}'),
        '\u{0161}' => ('s', '\u{030C}'),
        '\u{0162}' => ('T', '\u{0327}'),
        '\u{0163}' => ('t', '\u{0327}'),
        '\u{0164}' => ('T', '\u{030C}'),
        '\u{0165}' => ('t', '\u{030C}'),
        '\u{0168}' => ('U', '\u{0303}'),
        '\u{0169}' => ('u', '\u{0303}'),
        '\u{016A}' => ('U', '\u{0304}'),
        '\u{016B}' => ('u', '\u{0304}'),
        '\u{016C}' => ('U', '\u{0306}'),
        '\u{016D}' => ('u', '\u{0306}'),
        '\u{016E}' => ('U', '\u{030A}'),
        '\u{016F}' => ('u', '\u{030A}'),
        '\u{0170}' => ('U', '\u{030B}'),
        '\u{0171}' => ('u', '\u{030B}'),
        '\u{0172}' => ('U', '\u{0328}'),
        '\u{0173}' => ('u', '\u{0328}'),
        '\u{0174}' => ('W', '\u{0302}'),
        '\u{0175}' => ('w', '\u{0302}'),
        '\u{0176}' => ('Y', '\u{0302}'),
        '\u{0177}' => ('y', '\u{0302}'),
        '\u{0178}' => ('Y', '\u{0308}'),
        '\u{0179}' => ('Z', '\u{0301}'),
        '\u{017A}' => ('z', '\u{0301}'),
        '\u{017B}' => ('Z', '\u{0307}'),
        '\u{017C}' => ('z', '\u{0307}'),
        '\u{017D}' => ('Z', '\u{030C}'),
        '\u{017E}' => ('z', '\u{030C}'),

        // Common Latin Extended-B (U+0180..=U+024F)
        '\u{01A0}' => ('O', '\u{031B}'),
        '\u{01A1}' => ('o', '\u{031B}'),
        '\u{01AF}' => ('U', '\u{031B}'),
        '\u{01B0}' => ('u', '\u{031B}'),
        '\u{01CD}' => ('A', '\u{030C}'),
        '\u{01CE}' => ('a', '\u{030C}'),
        '\u{01CF}' => ('I', '\u{030C}'),
        '\u{01D0}' => ('i', '\u{030C}'),
        '\u{01D1}' => ('O', '\u{030C}'),
        '\u{01D2}' => ('o', '\u{030C}'),
        '\u{01D3}' => ('U', '\u{030C}'),
        '\u{01D4}' => ('u', '\u{030C}'),
        '\u{01D5}' => ('\u{00DC}', '\u{0304}'),
        '\u{01D6}' => ('\u{00FC}', '\u{0304}'),
        '\u{01D7}' => ('\u{00DC}', '\u{0301}'),
        '\u{01D8}' => ('\u{00FC}', '\u{0301}'),
        '\u{01D9}' => ('\u{00DC}', '\u{030C}'),
        '\u{01DA}' => ('\u{00FC}', '\u{030C}'),
        '\u{01DB}' => ('\u{00DC}', '\u{0300}'),
        '\u{01DC}' => ('\u{00FC}', '\u{0300}'),
        '\u{01DE}' => ('\u{00C4}', '\u{0304}'),
        '\u{01DF}' => ('\u{00E4}', '\u{0304}'),
        '\u{01E0}' => ('\u{0226}', '\u{0304}'),
        '\u{01E1}' => ('\u{0227}', '\u{0304}'),
        '\u{01E2}' => ('\u{00C6}', '\u{0304}'),
        '\u{01E3}' => ('\u{00E6}', '\u{0304}'),
        '\u{01E6}' => ('G', '\u{030C}'),
        '\u{01E7}' => ('g', '\u{030C}'),
        '\u{01E8}' => ('K', '\u{030C}'),
        '\u{01E9}' => ('k', '\u{030C}'),
        '\u{01EA}' => ('O', '\u{0328}'),
        '\u{01EB}' => ('o', '\u{0328}'),
        '\u{01EC}' => ('\u{01EA}', '\u{0304}'),
        '\u{01ED}' => ('\u{01EB}', '\u{0304}'),
        '\u{01F0}' => ('j', '\u{030C}'),
        '\u{01F4}' => ('G', '\u{0301}'),
        '\u{01F5}' => ('g', '\u{0301}'),
        '\u{01F8}' => ('N', '\u{0300}'),
        '\u{01F9}' => ('n', '\u{0300}'),
        '\u{01FA}' => ('\u{00C5}', '\u{0301}'),
        '\u{01FB}' => ('\u{00E5}', '\u{0301}'),
        '\u{01FC}' => ('\u{00C6}', '\u{0301}'),
        '\u{01FD}' => ('\u{00E6}', '\u{0301}'),
        '\u{01FE}' => ('\u{00D8}', '\u{0301}'),
        '\u{01FF}' => ('\u{00F8}', '\u{0301}'),
        '\u{0218}' => ('S', '\u{0326}'),
        '\u{0219}' => ('s', '\u{0326}'),
        '\u{021A}' => ('T', '\u{0326}'),
        '\u{021B}' => ('t', '\u{0326}'),
        '\u{0226}' => ('A', '\u{0307}'),
        '\u{0227}' => ('a', '\u{0307}'),
        '\u{0228}' => ('E', '\u{0327}'),
        '\u{0229}' => ('e', '\u{0327}'),
        '\u{022A}' => ('\u{00D6}', '\u{0304}'),
        '\u{022B}' => ('\u{00F6}', '\u{0304}'),
        '\u{022C}' => ('\u{00D5}', '\u{0304}'),
        '\u{022D}' => ('\u{00F5}', '\u{0304}'),
        '\u{022E}' => ('O', '\u{0307}'),
        '\u{022F}' => ('o', '\u{0307}'),
        '\u{0230}' => ('\u{022E}', '\u{0304}'),
        '\u{0231}' => ('\u{022F}', '\u{0304}'),
        '\u{0232}' => ('Y', '\u{0304}'),
        '\u{0233}' => ('y', '\u{0304}'),
        _ => return None,
    })
}

/// Validates a slice of `PfsEntry` records against the given `PortabilityProfile` and `TargetHostPlatform`.
///
/// Never silently drops, renames, or skips incompatible entries (`INV-018`).
pub fn validate_tree_portability(
    entries: &[PfsEntry],
    profile: PortabilityProfile,
    target: TargetHostPlatform,
    check_host_symlinks: bool,
) -> FsResult<Vec<PortabilityDiagnostic>> {
    let symlinks_ok = if check_host_symlinks {
        host_symlinks_supported()
    } else {
        true
    };
    Ok(validate_tree_portability_inner(
        entries,
        profile,
        target,
        check_host_symlinks,
        symlinks_ok,
    ))
}

/// Validates a tree and returns `Err(FsError::PortabilityViolation(...))` if any violation is found.
pub fn ensure_tree_portable(
    entries: &[PfsEntry],
    profile: PortabilityProfile,
    target: TargetHostPlatform,
    check_host_symlinks: bool,
) -> FsResult<()> {
    let diags = validate_tree_portability(entries, profile, target, check_host_symlinks)?;
    if diags.is_empty() {
        return Ok(());
    }
    let summary = diags
        .iter()
        .take(5)
        .map(|d| format!("{:?}({}): {}", d.kind, d.path, d.detail))
        .collect::<Vec<_>>()
        .join("; ");
    let suffix = if diags.len() > 5 {
        format!(" (+{} more)", diags.len() - 5)
    } else {
        String::new()
    };
    Err(FsError::PortabilityViolation(format!(
        "{} portability violation(s) for {:?}/{:?}: {}{}",
        diags.len(),
        profile,
        target,
        summary,
        suffix
    )))
}

#[derive(Debug, Clone, Copy)]
struct ValidationRules {
    check_windows_names: bool,
    check_forbidden_chars: bool,
    check_trailing_dot_space: bool,
    check_control_chars: bool,
    check_collisions: bool,
    check_symlinks: bool,
}

impl ValidationRules {
    fn for_target(
        profile: PortabilityProfile,
        target: TargetHostPlatform,
        check_host_symlinks: bool,
    ) -> Self {
        if profile == PortabilityProfile::Portable || target == TargetHostPlatform::PortableAll {
            return Self {
                check_windows_names: true,
                check_forbidden_chars: true,
                check_trailing_dot_space: true,
                check_control_chars: true,
                check_collisions: true,
                check_symlinks: check_host_symlinks && target == TargetHostPlatform::WindowsNtfs,
            };
        }

        match target {
            TargetHostPlatform::Linux => Self {
                check_windows_names: false,
                check_forbidden_chars: false,
                check_trailing_dot_space: false,
                check_control_chars: false,
                check_collisions: false,
                check_symlinks: false,
            },
            TargetHostPlatform::MacOsApfs => Self {
                check_windows_names: false,
                check_forbidden_chars: false,
                check_trailing_dot_space: false,
                check_control_chars: false,
                check_collisions: true,
                check_symlinks: false,
            },
            TargetHostPlatform::WindowsNtfs => Self {
                check_windows_names: true,
                check_forbidden_chars: true,
                check_trailing_dot_space: true,
                check_control_chars: true,
                check_collisions: true,
                check_symlinks: check_host_symlinks,
            },
            TargetHostPlatform::PortableAll => Self {
                check_windows_names: true,
                check_forbidden_chars: true,
                check_trailing_dot_space: true,
                check_control_chars: true,
                check_collisions: true,
                check_symlinks: false,
            },
        }
    }
}

fn validate_tree_portability_inner(
    entries: &[PfsEntry],
    profile: PortabilityProfile,
    target: TargetHostPlatform,
    check_host_symlinks: bool,
    symlinks_supported: bool,
) -> Vec<PortabilityDiagnostic> {
    let rules = ValidationRules::for_target(profile, target, check_host_symlinks);
    let platform_label = target.as_str().to_string();
    let mut diagnostics = Vec::new();
    let mut seen_entry_paths: HashSet<&str> = HashSet::new();

    // Per-directory maps for sibling collision detection:
    // parent_dir -> (folded_key -> first raw segment name)
    let mut exact_seen_segments: HashSet<(String, String)> = HashSet::new();
    let mut nfc_nfd_seen: HashMap<(String, String), String> = HashMap::new();
    let mut case_seen: HashMap<(String, String), String> = HashMap::new();

    for entry in entries {
        let path = entry.path.as_str();
        if !seen_entry_paths.insert(path) {
            diagnostics.push(PortabilityDiagnostic {
                path: entry.path.clone(),
                kind: PortabilityViolationKind::InvalidPath,
                target_platform: platform_label.clone(),
                detail: "duplicate entry path in tree".to_string(),
            });
            continue;
        }

        if let Some(reason) = invalid_path_reason(path) {
            diagnostics.push(PortabilityDiagnostic {
                path: entry.path.clone(),
                kind: PortabilityViolationKind::InvalidPath,
                target_platform: platform_label.clone(),
                detail: reason,
            });
            continue;
        }

        if rules.check_symlinks && entry.kind == PfsEntryKind::Symlink && !symlinks_supported {
            diagnostics.push(PortabilityDiagnostic {
                path: entry.path.clone(),
                kind: PortabilityViolationKind::UnsupportedSymlink,
                target_platform: platform_label.clone(),
                detail: format!(
                    "target host platform {:?} does not support creating symlink {:?}",
                    target, entry.path
                ),
            });
        }

        if entry.kind == PfsEntryKind::Symlink {
            match entry.symlink_target.as_deref() {
                None | Some("") => {
                    diagnostics.push(PortabilityDiagnostic {
                        path: entry.path.clone(),
                        kind: PortabilityViolationKind::InvalidPath,
                        target_platform: platform_label.clone(),
                        detail: "symlink entry missing non-empty target".to_string(),
                    });
                }
                Some(sym_target) => {
                    if sym_target.contains('\0') {
                        if rules.check_control_chars {
                            diagnostics.push(PortabilityDiagnostic {
                                path: entry.path.clone(),
                                kind: PortabilityViolationKind::ControlChar,
                                target_platform: platform_label.clone(),
                                detail: "symlink target contains NUL control character".to_string(),
                            });
                        } else {
                            diagnostics.push(PortabilityDiagnostic {
                                path: entry.path.clone(),
                                kind: PortabilityViolationKind::InvalidPath,
                                target_platform: platform_label.clone(),
                                detail: "symlink target contains NUL byte".to_string(),
                            });
                        }
                    } else if rules.check_control_chars
                        && sym_target.chars().any(|c| c < '\x20')
                    {
                        diagnostics.push(PortabilityDiagnostic {
                            path: entry.path.clone(),
                            kind: PortabilityViolationKind::ControlChar,
                            target_platform: platform_label.clone(),
                            detail: "symlink target contains ASCII control character (< 0x20)"
                                .to_string(),
                        });
                    }
                }
            }
        }

        let mut parent = String::new();
        for seg in path.split('/') {
            let full_seg_path = if parent.is_empty() {
                seg.to_string()
            } else {
                format!("{parent}/{seg}")
            };

            let is_new_segment = exact_seen_segments.insert((parent.clone(), seg.to_string()));
            if is_new_segment {
                check_segment_rules(
                    seg,
                    &full_seg_path,
                    &platform_label,
                    rules,
                    &mut diagnostics,
                );

                if rules.check_collisions {
                    let norm_key = canonical_fold_key(seg, false);
                    let case_key = canonical_fold_key(seg, true);

                    if let Some(existing) = nfc_nfd_seen.get(&(parent.clone(), norm_key.clone())) {
                        if existing != seg {
                            diagnostics.push(PortabilityDiagnostic {
                                path: full_seg_path.clone(),
                                kind: PortabilityViolationKind::UnicodeNormalizationCollision,
                                target_platform: platform_label.clone(),
                                detail: format!(
                                    "segment {:?} collides under Unicode NFC/NFD normalization with sibling {:?}",
                                    seg, existing
                                ),
                            });
                        }
                    } else {
                        nfc_nfd_seen.insert((parent.clone(), norm_key), seg.to_string());
                    }

                    if let Some(existing) = case_seen.get(&(parent.clone(), case_key.clone())) {
                        // Only emit CaseCollision if it wasn't already an identical-case NFD/NFC collision.
                        if existing != seg && canonical_fold_key(existing, false) != canonical_fold_key(seg, false) {
                            diagnostics.push(PortabilityDiagnostic {
                                path: full_seg_path.clone(),
                                kind: PortabilityViolationKind::CaseCollision,
                                target_platform: platform_label.clone(),
                                detail: format!(
                                    "segment {:?} collides case-insensitively with sibling {:?}",
                                    seg, existing
                                ),
                            });
                        }
                    } else {
                        case_seen.insert((parent.clone(), case_key), seg.to_string());
                    }
                }
            }

            parent = full_seg_path;
        }
    }

    diagnostics
}

fn invalid_path_reason(path: &str) -> Option<String> {
    if path.is_empty() {
        return Some("empty entry path".to_string());
    }
    if path.starts_with('/') {
        return Some("absolute leading '/' not allowed in tree path".to_string());
    }
    if path.contains('\0') {
        return Some("NUL byte not allowed in entry path".to_string());
    }
    if path.contains("//") {
        return Some("empty path segment '//' not allowed".to_string());
    }
    for seg in path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Some(format!("invalid path segment {:?}", seg));
        }
    }
    None
}

fn check_segment_rules(
    seg: &str,
    full_path: &str,
    platform_label: &str,
    rules: ValidationRules,
    diagnostics: &mut Vec<PortabilityDiagnostic>,
) {
    if rules.check_control_chars && seg.chars().any(|c| c < '\x20') {
        diagnostics.push(PortabilityDiagnostic {
            path: full_path.to_string(),
            kind: PortabilityViolationKind::ControlChar,
            target_platform: platform_label.to_string(),
            detail: format!("segment {:?} contains control character (< 0x20)", seg),
        });
    }

    if rules.check_forbidden_chars {
        if let Some(bad) = seg
            .chars()
            .find(|&c| matches!(c, '<' | '>' | ':' | '"' | '\\' | '|' | '?' | '*'))
        {
            diagnostics.push(PortabilityDiagnostic {
                path: full_path.to_string(),
                kind: PortabilityViolationKind::ForbiddenChar,
                target_platform: platform_label.to_string(),
                detail: format!("segment {:?} contains forbidden character {:?}", seg, bad),
            });
        }
    }

    if rules.check_trailing_dot_space && (seg.ends_with('.') || seg.ends_with(' ')) {
        diagnostics.push(PortabilityDiagnostic {
            path: full_path.to_string(),
            kind: PortabilityViolationKind::TrailingDotOrSpace,
            target_platform: platform_label.to_string(),
            detail: format!("segment {:?} ends with '.' or ' '", seg),
        });
    }

    if rules.check_windows_names {
        let stem = seg.split('.').next().unwrap_or(seg).to_ascii_uppercase();
        if WINDOWS_RESERVED_NAMES.contains(&stem.as_str()) {
            diagnostics.push(PortabilityDiagnostic {
                path: full_path.to_string(),
                kind: PortabilityViolationKind::WindowsReservedName,
                target_platform: platform_label.to_string(),
                detail: format!("segment {:?} uses Windows reserved device name {:?}", seg, stem),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_entry(path: &str) -> PfsEntry {
        PfsEntry {
            nlink: 1,
            canonical_inode_id: None,
            xattrs: std::collections::BTreeMap::new(),
            path: path.to_string(),
            kind: PfsEntryKind::File,
            mode: 0o644,
            uid: 0,
            gid: 0,
            size: 0,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            extents: Vec::new(),
            symlink_target: None,
        }
    }

    fn symlink_entry(path: &str, target: &str) -> PfsEntry {
        PfsEntry {
            nlink: 1,
            canonical_inode_id: None,
            xattrs: std::collections::BTreeMap::new(),
            path: path.to_string(),
            kind: PfsEntryKind::Symlink,
            mode: 0o777,
            uid: 0,
            gid: 0,
            size: 0,
            atime_ns: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            extents: Vec::new(),
            symlink_target: Some(target.to_string()),
        }
    }

    #[test]
    fn canonical_fold_key_normalizes_nfc_nfd_hangul_and_combining_marks() {
        assert_eq!(
            canonical_fold_key("caf\u{00E9}.txt", false),
            canonical_fold_key("cafe\u{0301}.txt", false)
        );
        assert_eq!(
            canonical_fold_key("CAF\u{00C9}.txt", true),
            canonical_fold_key("cafe\u{0301}.txt", true)
        );
        // Combining marks with distinct canonical combining classes sort deterministically.
        assert_eq!(
            canonical_fold_key("a\u{0301}\u{0327}", false),
            canonical_fold_key("a\u{0327}\u{0301}", false)
        );
        // Multi-level Latin Extended-B decomposition (ǻ = a + 030A + 0301)
        assert_eq!(
            canonical_fold_key("\u{01FB}", true),
            canonical_fold_key("A\u{030A}\u{0301}", true)
        );
        // Hangul NFC (한 = U+D55C) vs NFD (ᄒ + ᅡ + ᆫ)
        assert_eq!(
            canonical_fold_key("\u{D55C}", false),
            canonical_fold_key("\u{1112}\u{1161}\u{11AB}", false)
        );
    }

    #[test]
    fn portable_profile_rejects_all_cross_platform_hazards() {
        let entries = vec![
            file_entry("CON.txt"),
            file_entry("foo:bar"),
            file_entry("trailing."),
            file_entry("ctrl\x07name"),
            file_entry("ReadMe.md"),
            file_entry("readme.md"),
            file_entry("caf\u{00E9}.txt"),
            file_entry("cafe\u{0301}.txt"),
            symlink_entry("bad_link", "target\x01"),
        ];

        let diags = validate_tree_portability(
            &entries,
            PortabilityProfile::Portable,
            TargetHostPlatform::PortableAll,
            false,
        )
        .unwrap();

        let kinds: HashSet<PortabilityViolationKind> = diags.iter().map(|d| d.kind).collect();
        assert!(kinds.contains(&PortabilityViolationKind::WindowsReservedName));
        assert!(kinds.contains(&PortabilityViolationKind::ForbiddenChar));
        assert!(kinds.contains(&PortabilityViolationKind::TrailingDotOrSpace));
        assert!(kinds.contains(&PortabilityViolationKind::ControlChar));
        assert!(kinds.contains(&PortabilityViolationKind::CaseCollision));
        assert!(kinds.contains(&PortabilityViolationKind::UnicodeNormalizationCollision));

        let err = ensure_tree_portable(
            &entries,
            PortabilityProfile::Portable,
            TargetHostPlatform::PortableAll,
            false,
        )
        .unwrap_err();
        assert!(matches!(err, FsError::PortabilityViolation(_)));
    }

    #[test]
    fn native_linux_allows_case_and_nfd_but_rejects_invalid_paths() {
        let valid_linux = vec![
            file_entry("ReadMe.md"),
            file_entry("readme.md"),
            file_entry("caf\u{00E9}.txt"),
            file_entry("cafe\u{0301}.txt"),
            file_entry("CON.txt"),
            file_entry("foo:bar"),
            file_entry("trailing."),
            symlink_entry("link", "readme.md"),
        ];

        let diags = validate_tree_portability(
            &valid_linux,
            PortabilityProfile::Native,
            TargetHostPlatform::Linux,
            true,
        )
        .unwrap();
        assert!(diags.is_empty(), "expected no diagnostics, got {diags:?}");

        let invalid = vec![file_entry("../escape"), file_entry("bad\0path")];
        let invalid_diags = validate_tree_portability(
            &invalid,
            PortabilityProfile::Native,
            TargetHostPlatform::Linux,
            false,
        )
        .unwrap();
        assert_eq!(invalid_diags.len(), 2);
        assert!(invalid_diags
            .iter()
            .all(|d| d.kind == PortabilityViolationKind::InvalidPath));
    }

    #[test]
    fn native_macos_apfs_detects_case_and_unicode_collisions_only() {
        let entries = vec![
            file_entry("CON.txt"),
            file_entry("trailing."),
            file_entry("ReadMe.md"),
            file_entry("readme.md"),
            file_entry("caf\u{00E9}.txt"),
            file_entry("cafe\u{0301}.txt"),
        ];

        let diags = validate_tree_portability(
            &entries,
            PortabilityProfile::Native,
            TargetHostPlatform::MacOsApfs,
            true,
        )
        .unwrap();

        assert_eq!(diags.len(), 2, "expected 2 collision diagnostics, got {diags:?}");
        assert!(diags
            .iter()
            .any(|d| d.kind == PortabilityViolationKind::CaseCollision && d.path == "readme.md"));
        assert!(diags.iter().any(|d| {
            d.kind == PortabilityViolationKind::UnicodeNormalizationCollision
                && d.path == "cafe\u{0301}.txt"
        }));
    }

    #[test]
    fn native_windows_ntfs_detects_windows_rules_and_unsupported_symlinks() {
        let entries = vec![
            file_entry("CON.txt"),
            file_entry("foo:bar"),
            file_entry("trailing."),
            file_entry("ReadMe.md"),
            file_entry("readme.md"),
            file_entry("caf\u{00E9}.txt"),
            file_entry("cafe\u{0301}.txt"),
            symlink_entry("sym", "ReadMe.md"),
        ];

        let diags = validate_tree_portability_inner(
            &entries,
            PortabilityProfile::Native,
            TargetHostPlatform::WindowsNtfs,
            true,
            false,
        );

        let kinds: HashSet<PortabilityViolationKind> = diags.iter().map(|d| d.kind).collect();
        assert!(kinds.contains(&PortabilityViolationKind::WindowsReservedName));
        assert!(kinds.contains(&PortabilityViolationKind::ForbiddenChar));
        assert!(kinds.contains(&PortabilityViolationKind::TrailingDotOrSpace));
        assert!(kinds.contains(&PortabilityViolationKind::CaseCollision));
        assert!(kinds.contains(&PortabilityViolationKind::UnicodeNormalizationCollision));
        assert!(kinds.contains(&PortabilityViolationKind::UnsupportedSymlink));
    }

    #[test]
    fn nested_implicit_directory_collisions_are_caught() {
        let entries = vec![
            file_entry("Src/lib.rs"),
            file_entry("src/main.rs"),
        ];
        let diags = validate_tree_portability(
            &entries,
            PortabilityProfile::Portable,
            TargetHostPlatform::PortableAll,
            false,
        )
        .unwrap();
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].kind, PortabilityViolationKind::CaseCollision);
        assert_eq!(diags[0].path, "src");
    }
}
