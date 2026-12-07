use proto_common::{FsError, FsResult};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MerkleProof {
    pub leaf_index: usize,
    pub total_leaves: usize,
    /// Sibling hashes from leaf level up to root (length = ceil(log2(total_leaves))).
    pub siblings: Vec<([u8; 32], bool)>, // (hash, is_left_sibling)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MerkleTree {
    pub levels: Vec<Vec<[u8; 32]>>,
    pub root: [u8; 32],
}

fn hash_leaf(idx: usize, block: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[0x00]); // domain separation for leaf
    hasher.update(&(idx as u64).to_le_bytes());
    hasher.update(block);
    *hasher.finalize().as_bytes()
}

fn hash_internal(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&[0x01]); // domain separation for internal node
    hasher.update(left);
    hasher.update(right);
    *hasher.finalize().as_bytes()
}

impl MerkleTree {
    pub fn build(blocks: &[&[u8]]) -> Self {
        if blocks.is_empty() {
            let empty_root = *blake3::hash(b"EMPTY_MERKLE").as_bytes();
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
            let mut next = Vec::with_capacity((cur.len() + 1) / 2);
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

    pub fn proof_for_block(&self, leaf_index: usize) -> FsResult<MerkleProof> {
        let total_leaves = self.leaf_count();
        if leaf_index >= total_leaves {
            return Err(FsError::InvalidArgument("leaf index out of bounds".into()));
        }
        let mut siblings = Vec::new();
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

    pub fn verify_block(block: &[u8], proof: &MerkleProof, expected_root: &[u8; 32]) -> FsResult<()> {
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
