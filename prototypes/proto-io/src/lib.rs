pub mod fast_path;

#[cfg(target_os = "linux")]
pub mod fuse_linux;

pub use fast_path::{
    HandleCapabilities, HandleIoEngine, IoTelemetry, StatEntry,
};

#[cfg(target_os = "linux")]
pub use fuse_linux::{CoherenceMode, Fuse3Mount, FuserMount};
