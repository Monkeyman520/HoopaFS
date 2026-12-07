use proto_common::{DurabilityMode, FsError, FsResult};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// Host Native OS filesystem baseline at matched durability for Prototype C comparisons.
pub struct NativeFsBaseline {
    root: PathBuf,
}

impl NativeFsBaseline {
    pub fn open(root: &Path) -> FsResult<Self> {
        fs::create_dir_all(root).map_err(|e| FsError::Io(e.to_string()))?;
        for b in 0..=255u8 {
            fs::create_dir_all(root.join(format!("{b:02x}")))
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(Self {
            root: root.to_path_buf(),
        })
    }

    fn path_for(&self, id: u64) -> PathBuf {
        let shard = (id & 0xff) as u8;
        self.root
            .join(format!("{shard:02x}"))
            .join(format!("n_{id:08}.dat"))
    }

    pub fn write_file(&self, id: u64, data: &[u8], durability: DurabilityMode) -> FsResult<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(self.path_for(id))
            .map_err(|e| FsError::Io(e.to_string()))?;
        f.write_all(data).map_err(|e| FsError::Io(e.to_string()))?;
        if durability == DurabilityMode::Durable {
            f.sync_data().map_err(|e| FsError::Io(e.to_string()))?;
        }
        Ok(())
    }

    pub fn read_file(&self, id: u64) -> FsResult<Vec<u8>> {
        let mut f = File::open(self.path_for(id)).map_err(|_| FsError::NotFound)?;
        let mut out = Vec::new();
        f.read_to_end(&mut out)
            .map_err(|e| FsError::Io(e.to_string()))?;
        Ok(out)
    }
}
