use parking_lot::Mutex;
use proto_common::{BlobId, FsError, FsResult, LocationGen, PhysicalLocation};
use proto_layout::ObjectIndex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// 5-state Blob Lifecycle (`ADR-050`):
/// Staged -> Published -> Retired -> Reclaimable -> Deleted
/// `Retired -> Reclaimable` is mutually exclusive with acquiring new references,
/// and `Reclaimable` objects can NEVER be resurrected (`INV-022`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobLifecycleState {
    Staged,
    Published,
    Retired,
    Reclaimable,
    Deleted,
}

#[derive(Debug, Clone)]
struct BlobEntry {
    state: BlobLifecycleState,
    ref_count: usize,
    loc: PhysicalLocation,
}

pub struct BlobGcRegistry {
    blobs: Mutex<HashMap<BlobId, BlobEntry>>,
    index: Arc<ObjectIndex>,
    physically_deleted: Mutex<HashSet<BlobId>>,
}

impl BlobGcRegistry {
    pub fn new(index: Arc<ObjectIndex>) -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
            index,
            physically_deleted: Mutex::new(HashSet::new()),
        }
    }

    pub fn stage(&self, id: BlobId, loc: PhysicalLocation) -> FsResult<()> {
        let mut g = self.blobs.lock();
        if g.contains_key(&id) {
            return Err(FsError::AlreadyExists);
        }
        g.insert(
            id,
            BlobEntry {
                state: BlobLifecycleState::Staged,
                ref_count: 0,
                loc,
            },
        );
        self.index.insert_location(id, loc);
        Ok(())
    }

    pub fn publish(&self, id: BlobId) -> FsResult<()> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        match ent.state {
            BlobLifecycleState::Staged | BlobLifecycleState::Published => {
                ent.state = BlobLifecycleState::Published;
                ent.ref_count += 1;
                Ok(())
            }
            BlobLifecycleState::Retired => {
                // Retired -> Published allowed atomically before Reclaimable transition
                ent.state = BlobLifecycleState::Published;
                ent.ref_count += 1;
                Ok(())
            }
            BlobLifecycleState::Reclaimable | BlobLifecycleState::Deleted => {
                // INV-022: Reclaimable/Deleted objects MUST NEVER be resurrected!
                Err(FsError::Conflict(format!(
                    "cannot resurrect {:?} blob {id}",
                    ent.state
                )))
            }
        }
    }

    /// Acquires an additional reference; fails if already `Reclaimable` or `Deleted` (`INV-022`).
    pub fn try_acquire_ref(&self, id: BlobId) -> FsResult<()> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        match ent.state {
            BlobLifecycleState::Published | BlobLifecycleState::Retired => {
                ent.state = BlobLifecycleState::Published;
                ent.ref_count += 1;
                Ok(())
            }
            BlobLifecycleState::Staged => Err(FsError::Conflict("blob still staged".into())),
            BlobLifecycleState::Reclaimable | BlobLifecycleState::Deleted => Err(FsError::Conflict(
                format!("cannot acquire ref on {:?} blob {id}", ent.state),
            )),
        }
    }

    /// Releases a reference; transitions `Published -> Retired` when `ref_count == 0`,
    /// WITHOUT immediately deleting (`INV-009`).
    pub fn release_ref(&self, id: BlobId) -> FsResult<BlobLifecycleState> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        ent.ref_count = ent.ref_count.saturating_sub(1);
        if ent.ref_count == 0
            && matches!(
                ent.state,
                BlobLifecycleState::Published | BlobLifecycleState::Staged
            )
        {
            ent.state = BlobLifecycleState::Retired;
        }
        Ok(ent.state)
    }

    pub fn expire_staged(&self, id: BlobId) -> FsResult<()> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        if ent.state == BlobLifecycleState::Staged {
            ent.state = BlobLifecycleState::Retired;
        }
        Ok(())
    }

    /// Mutually exclusive transition `Retired -> Reclaimable` after verifying authoritative roots
    /// (`authoritative_roots`) and ensuring zero active `ReaderPin`s on its segment (`INV-009`, `INV-022`).
    pub fn sweep_to_reclaimable(&self, authoritative_roots: &HashSet<BlobId>) -> Vec<BlobId> {
        let mut g = self.blobs.lock();
        let mut transitioned = Vec::new();
        for (&id, ent) in g.iter_mut() {
            if ent.state == BlobLifecycleState::Retired
                && ent.ref_count == 0
                && !authoritative_roots.contains(&id)
                && self.index.total_pins_on_segment(ent.loc.segment_id) == 0
            {
                ent.state = BlobLifecycleState::Reclaimable;
                transitioned.push(id);
            }
        }
        transitioned
    }

    /// Idempotent physical deletion (`Reclaimable -> Deleted`). Calling twice on an already
    /// `Deleted` blob succeeds idempotently.
    pub fn physical_delete_idempotent(&self, id: BlobId) -> FsResult<bool> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        match ent.state {
            BlobLifecycleState::Reclaimable => {
                if self.index.total_pins_on_segment(ent.loc.segment_id) > 0 {
                    return Ok(false); // Defer until ReaderPin exits (INV-023)
                }
                self.index.remove_location(id);
                self.physically_deleted.lock().insert(id);
                ent.state = BlobLifecycleState::Deleted;
                Ok(true)
            }
            BlobLifecycleState::Deleted => Ok(false), // Idempotent no-op
            other => Err(FsError::Conflict(format!(
                "cannot physically delete blob {id} in state {other:?}"
            ))),
        }
    }

    /// Compaction location swap: updates `LocationGeneration` after new copy verification (`INV-023`).
    pub fn update_compacted_location(&self, id: BlobId, new_loc: PhysicalLocation) -> FsResult<LocationGen> {
        let mut g = self.blobs.lock();
        let ent = g.get_mut(&id).ok_or(FsError::NotFound)?;
        if matches!(
            ent.state,
            BlobLifecycleState::Reclaimable | BlobLifecycleState::Deleted
        ) {
            return Err(FsError::Conflict("cannot compact reclaimable/deleted blob".into()));
        }
        let next_gen = LocationGen(ent.loc.location_gen.0 + 1);
        let mut updated = new_loc;
        updated.location_gen = next_gen;
        ent.loc = updated;
        self.index.insert_location(id, updated);
        Ok(next_gen)
    }

    pub fn state_of(&self, id: BlobId) -> Option<BlobLifecycleState> {
        self.blobs.lock().get(&id).map(|e| e.state)
    }

    pub fn is_physically_deleted(&self, id: BlobId) -> bool {
        self.physically_deleted.lock().contains(&id)
    }
}
