//! Byte-for-byte record of how each persisted manager record encodes.
//!
//! # What a failure here MEANS, and what it does NOT mean
//!
//! A red test in this file says: **you changed a format that is already on disk
//! in a running cluster.** The response is never "update the recorded bytes".
//! It is:
//!
//! 1. bump that record's `FORMAT_VERSION` in `persist/records.rs`;
//! 2. add a subcommand to the conversion binary that
//!    rewrites existing values into the new shape (a minor-version release);
//! 3. re-record the bytes IN THE SAME COMMIT as those two, so the recorded
//!    value and the version it belongs to move together.
//!
//! Doing only step 3 leaves every stored record unreadable by the binary that
//! is supposed to read it — and because `persist::decode` verifies rather than
//! guesses, the failure lands as a manager that will not take leadership, at
//! the worst possible moment.
//!
//! # Why this file exists at all
//!
//! Until these records were split out of `manager_rpc.rs`, editing one forced a
//! `WIRE_VERSION` bump, which forced a stop-the-world deploy. That was ACCIDENTAL
//! protection — the guard came from the record sharing a file with the wire
//! schema, not from anyone deciding persisted formats deserved a guard. Moving
//! the records here removes it. Handing back a narrower but deliberate guard is
//! the point: a wire bump was far too blunt (it also stopped every PS and EN for
//! a change none of them could see), and nothing at all would be far too loose.
//!
//! # Why a byte record is legitimate here
//!
//! The same objection applies that applied to the deleted schema fingerprint:
//! false alarms teach the reflex of refreshing a recorded value, and that reflex
//! is how a real change once shipped. Two things invert it here. The fingerprint
//! hashed SOURCE, so comments and reordered imports moved it; this records the
//! ENCODING, which only a layout or type change moves. And the fingerprint
//! covered the cluster-internal wire, where an in-place edit IS the right answer
//! (bump, stop the world) — so it fired on changes whose correct response was
//! "yes, I know". On a PERSISTED record an in-place edit is never the right
//! answer, so a red here is the rule speaking, not noise.
//!
//! One shape can still breed the reflex, and it is named here rather than left
//! to be discovered under pressure: a MASS red, every record at once, from
//! rkyv's archived format moving under a dependency bump or a feature another
//! crate turns on (Cargo unifies features, and several crates depend on rkyv
//! independently). No per-record fix expresses that. The answer is the same
//! machinery at a larger size — every record's `FORMAT_VERSION` moves, one
//! conversion rewrites everything, all of it in one commit — and NOT a
//! re-record.

use super::records::{
    AuditRecord, DiskRecord, ExtentRecord, MemberRecord, NamespaceRecord, NodeRecord,
    PartitionRecord, RangeRecord, RegionRecord, RuntimeOverrideRecord, StreamRecord,
    PrincipalAccountRecord, WalDropRecord,
};
use super::{decode, encode, PersistRecord};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Every field a distinct, non-default value.
///
/// Distinctness is load-bearing, not tidiness: adjacent same-typed fields
/// holding the same value make a SWAP of those two fields invisible to a byte
/// record, which is the one defect this file is least able to survive — it
/// would re-encode identically while meaning something else entirely.
fn audit_fixture() -> AuditRecord {
    AuditRecord {
        op: 0x11,
        node_id: 0x2122232425262728,
        extent_id: 0x3132333435363738,
        by: "by-field".to_string(),
        reason: "reason-field".to_string(),
        result_code: 0x41,
        result_message: "result-message-field".to_string(),
        ts_ns: 0x5152535455565758,
    }
}

fn principal_fixture() -> PrincipalAccountRecord {
    PrincipalAccountRecord {
        // Recorded before the field was renamed from `tenant`; unchanged bytes
        // are the evidence the rename moved no layout.
        principal: "tenant-field".to_string(),
        credential_hash: {
            // Not all-equal bytes: a truncation or an off-by-one inside the
            // array has to be able to show up.
            let mut h = [0u8; 32];
            for (i, b) in h.iter_mut().enumerate() {
                *b = (i as u8).wrapping_mul(7).wrapping_add(3);
            }
            h
        },
        allowed_prefixes: vec![b"alpha/".to_vec(), b"beta/".to_vec()],
    }
}

fn namespace_fixture() -> NamespaceRecord {
    NamespaceRecord {
        name: "name-field".to_string(),
        prefix: b"prefix-field/".to_vec(),
        presplit: vec![b"cut-one".to_vec(), b"cut-two".to_vec()],
        created_at: 0x6162636465666768,
    }
}

fn runtime_override_fixture() -> RuntimeOverrideRecord {
    RuntimeOverrideRecord {
        key: "role.flag-field".to_string(),
        value: "value-field".to_string(),
        set_by: "set-by-field".to_string(),
        set_at: 0x6162636465666768,
    }
}

fn wal_drop_fixture() -> WalDropRecord {
    WalDropRecord {
        extent_id: 0x1112131415161718,
        offset: 0x2122232425262728,
        len: 0x3132333435363738,
        part_id: 0x4142434445464748,
        by: "by-field".to_string(),
        at: 0x6162636465666768,
    }
}

fn member_fixture() -> MemberRecord {
    MemberRecord {
        address: "member-address-field".to_string(),
        joined_at_ms: 0x6162636465666768,
        left_at_ms: 0x7172737475767778,
    }
}

fn disk_fixture() -> DiskRecord {
    DiskRecord {
        disk_id: 0x7172737475767778,
        // NOT the default: `false` is what a zeroed record reads as, so a
        // fixture carrying the default cannot show a field that stopped being
        // written at all.
        online: false,
        uuid: "uuid-field".to_string(),
    }
}

fn node_fixture() -> NodeRecord {
    NodeRecord {
        node_id: 0x8182838485868788,
        address: "address-field".to_string(),
        // Distinct values, and distinct LENGTHS from `shard_ports`, so a swap
        // of the two vectors cannot re-encode identically.
        disks: vec![0x11, 0x22, 0x33],
        shard_ports: vec![0x4455, 0x6677],
        control_address: "control-address-field".to_string(),
        node_uuid: "node-uuid-field".to_string(),
    }
}

fn stream_fixture() -> StreamRecord {
    StreamRecord {
        stream_id: 0x9192939495969798,
        extent_ids: vec![0xA1, 0xB2, 0xC3],
        ec_data_shard: 4,
        // Different from `ec_data_shard`: two adjacent u32s holding the same
        // value make a swap of them invisible.
        ec_parity_shard: 2,
        replicates: 3,
    }
}

fn partition_fixture() -> PartitionRecord {
    PartitionRecord {
        part_id: 0xC1C2C3C4C5C6C7C8,
        // All three distinct, so a mis-ordered conversion shows up.
        log_stream: 0x11,
        row_stream: 0x22,
        meta_stream: 0x33,
        rg: Some(RangeRecord {
            start_key: b"start-key".to_vec(),
            end_key: b"end-key".to_vec(),
        }),
    }
}

fn region_fixture() -> RegionRecord {
    RegionRecord {
        rg: Some(RangeRecord {
            start_key: b"region-start".to_vec(),
            end_key: b"region-end".to_vec(),
        }),
        part_id: 0xD1,
        ps_id: 0xD2,
        log_stream: 0xD3,
        row_stream: 0xD4,
        meta_stream: 0xD5,
        region_epoch: 0xD6,
    }
}

fn extent_fixture() -> ExtentRecord {
    ExtentRecord {
        extent_id: 0xE1E2E3E4E5E6E7E8,
        // Distinct lengths as well as contents: swapping two of these vectors
        // must move bytes.
        replicates: vec![3, 1, 4],
        parity: vec![9],
        eversion: 7,
        refs: 2,
        sealed_length: 16 * 1024 * 1024 * 1024,
        sealed: true,
        avali: 0b1011,
        replicate_disks: vec![11, 12, 13],
        parity_disks: vec![14],
        // NOT equal to `sealed`: two adjacent bools holding the same value hide
        // a swap of them.
        ec_converted: false,
    }
}

/// The recorded encodings. Read the file header before changing one.
const AUDIT_FROZEN: &str = "41554d470101726561736f6e2d6669656c64726573756c742d6d6573736167652d6669656c6411000000000000002827262524232221383736353433323162792d6669656c648c000000c0ffffff4100000094000000c0ffffff000000005857565554535251";
const PRINCIPAL_FROZEN: &str = "41554d47020174656e616e742d6669656c64616c7068612f626574612f00f4ffffff06000000f2ffffff050000008c000000d8ffffff030a11181f262d343b424950575e656c737a81888f969da4abb2b9c0c7ced5dcc8ffffff02000000";
const STREAM_FROZEN: &str = "41554d470501a100000000000000b200000000000000c3000000000000009897969594939291e0ffffff0300000004000000020000000300000000000000";
const PARTITION_FROZEN: &str = "41554d47080173746172742d6b6579656e642d6b6579c8c7c6c5c4c3c2c111000000000000002200000000000000330000000000000001000000ccffffff09000000cdffffff0700000000000000";
const REGION_FROZEN: &str = "41554d470901726567696f6e2d7374617274726567696f6e2d656e64000001000000e4ffffff0c000000e8ffffff0a00000000000000d100000000000000d200000000000000d300000000000000d400000000000000d500000000000000d600000000000000";
const EXTENT_FROZEN: &str = "41554d47040203000000000000000100000000000000040000000000000009000000000000000b000000000000000c000000000000000d000000000000000e00000000000000e8e7e6e5e4e3e2e1b8ffffff03000000c8ffffff01000000070000000000000002000000000000000000000004000000010000000b000000a8ffffff03000000b8ffffff010000000000000000000000";
const NODE_FROZEN: &str = "41554d470601616464726573732d6669656c6400000011000000000000002200000000000000330000000000000055447766636f6e74726f6c2d616464726573732d6669656c646e6f64652d757569642d6669656c6488878685848382818d000000a8ffffffb0ffffff03000000c0ffffff0200000095000000bcffffff8f000000c9ffffff";
const MEMBER_FROZEN: &str = "41554d470b016d656d6265722d616464726573732d6669656c640000000094000000e8ffffff68676665646362617877767574737271";
const RUNTIME_OVERRIDE_FROZEN: &str = "41554d470c01726f6c652e666c61672d6669656c6476616c75652d6669656c647365742d62792d6669656c6400008f000000d8ffffff8b000000dfffffff8c000000e2ffffff6867666564636261";
const WAL_DROP_FROZEN: &str = "41554d470d01181716151413121128272625242322213837363534333231484746454443424162792d6669656c646867666564636261";
const DISK_FROZEN: &str = "41554d470701757569642d6669656c640000000000007877767574737271000000008a000000e4ffffff00000000";
const NAMESPACE_FROZEN: &str = "41554d4703026e616d652d6669656c647072656669782d6669656c642f6375742d6f6e656375742d74776f000000efffffff07000000eeffffff070000008a000000c8ffffffcaffffff0d000000e0ffffff020000006867666564636261";

#[test]
fn the_persisted_encodings_are_frozen() {
    for (name, actual, frozen) in [
        ("audit", hex(&encode(&audit_fixture())), AUDIT_FROZEN),
        ("principal", hex(&encode(&principal_fixture())), PRINCIPAL_FROZEN),
        ("namespace", hex(&encode(&namespace_fixture())), NAMESPACE_FROZEN),
        ("disk", hex(&encode(&disk_fixture())), DISK_FROZEN),
        ("node", hex(&encode(&node_fixture())), NODE_FROZEN),
        ("stream", hex(&encode(&stream_fixture())), STREAM_FROZEN),
        ("partition", hex(&encode(&partition_fixture())), PARTITION_FROZEN),
        ("region", hex(&encode(&region_fixture())), REGION_FROZEN),
        ("extent", hex(&encode(&extent_fixture())), EXTENT_FROZEN),
        ("member", hex(&encode(&member_fixture())), MEMBER_FROZEN),
        ("runtime override", hex(&encode(&runtime_override_fixture())), RUNTIME_OVERRIDE_FROZEN),
        ("wal drop", hex(&encode(&wal_drop_fixture())), WAL_DROP_FROZEN),
    ] {
        assert_eq!(
            actual, frozen,
            "the persisted encoding of the {name} record MOVED. Read this file's \
             header: bump its FORMAT_VERSION and add a conversion, then \
             re-record — never re-record alone.\n  actual: {actual}"
        );
    }
}

/// The recorded value is decoded back, so a mistyped digit cannot be frozen in
/// as the contract. Test 1 alone would happily pin a string that no encoder
/// produces and no decoder accepts.
#[test]
fn every_recorded_encoding_is_a_value_this_binary_can_read_back() {
    let raw = encode(&audit_fixture());
    let back: AuditRecord = decode("mgr_audit_log/x", &raw).expect("audit decodes");
    assert_eq!(back.by, "by-field");
    assert_eq!(back.result_message, "result-message-field");

    let raw = encode(&principal_fixture());
    let back: PrincipalAccountRecord = decode("principal/p", &raw).expect("principal decodes");
    assert_eq!(back.principal, "tenant-field");
    assert_eq!(back.allowed_prefixes.len(), 2);

    let raw = encode(&namespace_fixture());
    let back: NamespaceRecord = decode("namespace/n", &raw).expect("namespace decodes");
    assert_eq!(back.prefix, b"prefix-field/");
    assert_eq!(back.presplit.len(), 2);

    let raw = encode(&member_fixture());
    let back: MemberRecord = decode("psMembers/1", &raw).expect("member decodes");
    assert_eq!(back, member_fixture());

    let raw = encode(&runtime_override_fixture());
    let back: RuntimeOverrideRecord =
        decode("runtimeConfig/ps.x", &raw).expect("runtime override decodes");
    assert_eq!(back, runtime_override_fixture());

    let raw = encode(&wal_drop_fixture());
    let back: WalDropRecord = decode("walDrop/1/2", &raw).expect("wal drop decodes");
    assert_eq!(back, wal_drop_fixture());
}

/// The envelope is the first six bytes of every record, and the version in it
/// is the one the freeze is recorded AT. Pinned separately so that a bump
/// without a re-record fails HERE, naming the version, rather than only as an
/// opaque hex diff above.
#[test]
fn each_frozen_encoding_carries_the_version_it_was_recorded_at() {
    for (name, frozen, record_type, version) in [
        (
            "audit",
            AUDIT_FROZEN,
            AuditRecord::RECORD_TYPE,
            AuditRecord::FORMAT_VERSION,
        ),
        (
            "principal",
            PRINCIPAL_FROZEN,
            PrincipalAccountRecord::RECORD_TYPE,
            PrincipalAccountRecord::FORMAT_VERSION,
        ),
        (
            "namespace",
            NAMESPACE_FROZEN,
            NamespaceRecord::RECORD_TYPE,
            NamespaceRecord::FORMAT_VERSION,
        ),
        (
            "disk",
            DISK_FROZEN,
            DiskRecord::RECORD_TYPE,
            DiskRecord::FORMAT_VERSION,
        ),
        (
            "node",
            NODE_FROZEN,
            NodeRecord::RECORD_TYPE,
            NodeRecord::FORMAT_VERSION,
        ),
        (
            "stream",
            STREAM_FROZEN,
            StreamRecord::RECORD_TYPE,
            StreamRecord::FORMAT_VERSION,
        ),
        (
            "partition",
            PARTITION_FROZEN,
            PartitionRecord::RECORD_TYPE,
            PartitionRecord::FORMAT_VERSION,
        ),
        (
            "region",
            REGION_FROZEN,
            RegionRecord::RECORD_TYPE,
            RegionRecord::FORMAT_VERSION,
        ),
        (
            "extent",
            EXTENT_FROZEN,
            ExtentRecord::RECORD_TYPE,
            ExtentRecord::FORMAT_VERSION,
        ),
        (
            "member",
            MEMBER_FROZEN,
            MemberRecord::RECORD_TYPE,
            MemberRecord::FORMAT_VERSION,
        ),
        (
            "runtime override",
            RUNTIME_OVERRIDE_FROZEN,
            RuntimeOverrideRecord::RECORD_TYPE,
            RuntimeOverrideRecord::FORMAT_VERSION,
        ),
        (
            "wal drop",
            WAL_DROP_FROZEN,
            WalDropRecord::RECORD_TYPE,
            WalDropRecord::FORMAT_VERSION,
        ),
    ] {
        assert_eq!(&frozen[0..8], "41554d47", "{name}: magic");
        assert_eq!(
            u8::from_str_radix(&frozen[8..10], 16).unwrap(),
            record_type,
            "{name}: record type"
        );
        assert_eq!(
            u8::from_str_radix(&frozen[10..12], 16).unwrap(),
            version,
            "{name}: the recorded bytes are at a different FORMAT_VERSION than \
             the record claims — a bump landed without re-recording, or the \
             reverse"
        );
    }
}




