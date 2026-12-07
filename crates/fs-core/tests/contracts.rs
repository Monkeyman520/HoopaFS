use fs_core::{
    BackendCapabilities, FilesystemProfile, FormatHeader, FsError, CURRENT_FORMAT_VERSION,
    FORMAT_HEADER_LEN, MAGIC_PACK, MAGIC_WAL,
};

#[test]
fn fs_core_has_zero_forbidden_dependencies() {
    let manifest = include_str!("../Cargo.toml");
    for forbidden in ["redb", "rusqlite", "tokio", "axum", "rmcp", "fuser", "opendal"] {
        assert!(
            !manifest.contains(forbidden),
            "fs-core Cargo.toml must never depend on {forbidden} (ADR-0001)"
        );
    }
}

#[test]
fn format_header_roundtrip_and_incompat_rejection() {
    let hdr = FormatHeader::new(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0b01, 0b10, 0b100);
    let bytes = hdr.encode();
    assert_eq!(bytes.len(), FORMAT_HEADER_LEN);
    let decoded = FormatHeader::decode(&bytes).expect("decode header");
    assert_eq!(decoded, hdr);
    decoded
        .validate(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0b10)
        .expect("known incompat accepted");

    let err = decoded
        .validate(MAGIC_WAL, CURRENT_FORMAT_VERSION, 0)
        .unwrap_err();
    assert!(matches!(err, FsError::IncompatibleFormat(_)));

    let err_magic = decoded
        .validate(MAGIC_PACK, CURRENT_FORMAT_VERSION, 0b10)
        .unwrap_err();
    assert!(matches!(err_magic, FsError::IncompatibleFormat(_)));

    let mut corrupted = bytes;
    corrupted[10] ^= 0xff;
    let err_crc = FormatHeader::decode(&corrupted).unwrap_err();
    assert!(matches!(err_crc, FsError::CorruptionDetected(_)));
}

#[test]
fn filesystem_profile_rejects_durable_on_volatile_backend() {
    let volatile = BackendCapabilities {
        durable_persistence: false,
        ..Default::default()
    };
    let durable = BackendCapabilities::default();

    assert!(FilesystemProfile::EphemeralAgent
        .validate(&volatile, &volatile)
        .is_ok());
    let err = FilesystemProfile::DurableStorage
        .validate(&volatile, &durable)
        .unwrap_err();
    assert!(matches!(err, FsError::CapabilityUnsupported(_)));
    let err2 = FilesystemProfile::PortableWorkspace
        .validate(&durable, &volatile)
        .unwrap_err();
    assert!(matches!(err2, FsError::CapabilityUnsupported(_)));
}
