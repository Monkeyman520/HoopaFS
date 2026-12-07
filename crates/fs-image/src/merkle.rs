use fs_core::{FsError, FsResult};
use serde::{Deserialize, Serialize};

/// $O(\log N)$ inclusion proof for one `64 KiB` block in a `.pfs` image (`INV-026`, `INV-031`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MerkleProof {
    pub leaf_index: usize,
    pub total_leaves: usize,
    /// Sibling hashes from leaf level up to root (`(sibling_hash, sibling_is_left)`).
    pub siblings: Vec<([u8; 32], bool)>,
}

/// Binary BLAKE3 Merkle tree over `64 KiB` data blocks (`ADR-0006`, `ADR-0010`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MerkleTree {
    pub levels: Vec<Vec<[u8; 32]>>,
    pub root: [u8; 32],
}

fn hash_leaf(idx: usize, block: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[0x00]);
    hasher.update(&(idx as u64).to_le_bytes());
    hasher.update(block);
    *hasher.finalize().as_bytes()
}

fn hash_internal(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[0x01]);
    hasher.update(left);
    hasher.update(right);
    *hasher.finalize().as_bytes()
}

impl MerkleTree {
    pub fn build(blocks: &[&[u8]]) -> Self {
        if blocks.is_empty() {
            let empty_root = hash_leaf(0, b"");
            return Self {
                levels: vec![vec![empty_root]],
                root: empty_root,
            };
        }
        let leaves: Vec<[u8; 32]> = blocks
            .iter()
            .enumerate()
            .map(|(i, b)| hash_leaf(i, b))
            .collect();
        let mut levels = vec![leaves];
        while levels.last().unwrap().len() > 1 {
            let cur = levels.last().unwrap();
            let mut next = Vec::with_capacity(cur.len().div_ceil(2));
            let mut i = 0;
            while i < cur.len() {
                let left = cur[i];
                let right = if i + 1 < cur.len() { cur[i + 1] } else { cur[i] };
                next.push(hash_internal(&left, &right));
                i += 2;
            }
            levels.push(next);
        }
        let root = levels.last().unwrap()[0];
        Self { levels, root }
    }

    pub fn leaf_count(&self) -> usize {
        self.levels.first().map(|l| l.len()).unwrap_or(0)
    }

    /// Validates internal tree level consistency and matches `expected_leaf_count` & `expected_root`
    /// so tampered intermediate Merkle nodes cannot spoof block proofs (`INV-026`).
    pub fn validate_structure(
        &self,
        expected_leaf_count: usize,
        expected_root: &[u8; 32],
    ) -> FsResult<()> {
        if self.levels.is_empty() {
            return Err(FsError::CorruptionDetected("empty merkle tree".into()));
        }
        if self.leaf_count() != expected_leaf_count {
            return Err(FsError::CorruptionDetected(format!(
                "merkle leaf count mismatch: got {}, expected {}",
                self.leaf_count(),
                expected_leaf_count
            )));
        }
        for lvl_idx in 0..self.levels.len() - 1 {
            let cur = &self.levels[lvl_idx];
            let next = &self.levels[lvl_idx + 1];
            let expected_next_len = cur.len().div_ceil(2);
            if next.len() != expected_next_len {
                return Err(FsError::CorruptionDetected(
                    "malformed merkle tree level width".into(),
                ));
            }
            for (j, expected_parent) in next.iter().enumerate() {
                let left = cur[j * 2];
                let right = if j * 2 + 1 < cur.len() {
                    cur[j * 2 + 1]
                } else {
                    cur[j * 2]
                };
                if hash_internal(&left, &right) != *expected_parent {
                    return Err(FsError::CorruptionDetected(
                        "merkle internal node hash mismatch".into(),
                    ));
                }
            }
        }
        let top = self.levels.last().unwrap();
        if top.len() != 1 || top[0] != self.root || &self.root != expected_root {
            return Err(FsError::CorruptionDetected(
                "merkle root hash mismatch".into(),
            ));
        }
        Ok(())
    }

    pub fn proof_for_block(&self, leaf_index: usize) -> FsResult<MerkleProof> {
        let total_leaves = self.leaf_count();
        if leaf_index >= total_leaves {
            return Err(FsError::InvalidArgument(format!(
                "merkle leaf index {leaf_index} >= {total_leaves}"
            )));
        }
        let mut siblings = Vec::with_capacity(self.levels.len().saturating_sub(1));
        let mut idx = leaf_index;
        for level in &self.levels[..self.levels.len() - 1] {
            let is_right = idx % 2 == 1;
            let sib_idx = if is_right {
                idx - 1
            } else if idx + 1 < level.len() {
                idx + 1
            } else {
                idx
            };
            siblings.push((level[sib_idx], is_right));
            idx /= 2;
        }
        Ok(MerkleProof {
            leaf_index,
            total_leaves,
            siblings,
        })
    }

    pub fn verify_block(
        block: &[u8],
        proof: &MerkleProof,
        expected_root: &[u8; 32],
    ) -> FsResult<()> {
        let mut cur = hash_leaf(proof.leaf_index, block);
        for &(sib, sib_is_left) in &proof.siblings {
            cur = if sib_is_left {
                hash_internal(&sib, &cur)
            } else {
                hash_internal(&cur, &sib)
            };
        }
        if &cur != expected_root {
            return Err(FsError::CorruptionDetected(format!(
                "BLAKE3 Merkle proof mismatch at 64KiB block {}",
                proof.leaf_index
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merkle_roundtrip_and_tamper_detection() {
        let b0 = vec![0xAAu8; 64 * 1024];
        let b1 = vec![0xBBu8; 64 * 1024];
        let b2 = vec![0xCCu8; 1234];
        let tree = MerkleTree::build(&[&b0, &b1, &b2]);
        assert!(tree.validate_structure(3, &tree.root).is_ok());

        for (idx, blk) in [(&b0, 0), (&b1, 1), (&b2, 2)] {
            let proof = tree.proof_for_block(blk).unwrap();
            assert!(MerkleTree::verify_block(idx, &proof, &tree.root).is_ok());
        }

        let mut bad = b1.clone();
        bad[42] ^= 0x01;
        let p1 = tree.proof_for_block(1).unwrap();
        assert!(matches!(
            MerkleTree::verify_block(&bad, &p1, &tree.root),
            Err(FsError::CorruptionDetected(_))
        ));

        let mut bad_tree = tree.clone();
        bad_tree.levels[1][0][0] ^= 0xFF;
        assert!(matches!(
            bad_tree.validate_structure(3, &tree.root),
            Err(FsError::CorruptionDetected(_))
        ));
    }
}
