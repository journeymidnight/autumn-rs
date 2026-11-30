//! `autumn-convert disk-records`: a format-1 `disks/<id>` (it carried
//! `online`) refuses the manager's replay until converted; the conversion
//! is idempotent, a dry run writes nothing, and it refuses while a manager
//! leads. Requires the `etcd` binary on `$PATH`.

mod support;

use autumn_manager::disk_convert::{convert_disk_records, encode_v1, Report};
use autumn_manager::AutumnManager;

use support::start_etcd;

#[test]
fn a_format_1_disk_record_is_converted_and_then_replays() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, endpoint) = start_etcd().await;
        let etcd = autumn_etcd::EtcdClient::connect(&endpoint).await.expect("etcd");
        let v1 = encode_v1(7, false, "disk-uuid-7");
        etcd.put(b"disks/7", v1.as_slice()).await.expect("seed");

        let refused = AutumnManager::new_with_etcd(vec![endpoint.clone()], support::manager_identity()).await;
        let msg = format!("{:#}", refused.err().expect("replay read a format-1 disk record"));
        assert!(msg.contains("disks/7") && msg.contains("conversion"), "{msg}");

        let dry = convert_disk_records(&etcd, true).await.expect("dry run");
        assert_eq!(dry, Report { converted: 1, already: 0 });
        assert_eq!(etcd.get(b"disks/7").await.unwrap().kvs[0].value, v1, "a dry run wrote");

        let done = convert_disk_records(&etcd, false).await.expect("convert");
        assert_eq!(done, Report { converted: 1, already: 0 });
        let again = convert_disk_records(&etcd, false).await.expect("rerun");
        assert_eq!(again, Report { converted: 0, already: 1 });

        let m = AutumnManager::new_with_etcd(vec![endpoint.clone()], support::manager_identity())
            .await
            .expect("the converted record replays");
        let err = convert_disk_records(&etcd, false).await.expect_err("converted under a leading manager");
        assert!(format!("{err:#}").contains("stop every manager"), "{err:#}");
        drop(m);
    });
}

#[test]
fn an_undecodable_disk_record_stops_the_conversion_before_any_write() {
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_etcd_guard, endpoint) = start_etcd().await;
        let etcd = autumn_etcd::EtcdClient::connect(&endpoint).await.expect("etcd");
        let v1 = encode_v1(7, true, "disk-uuid-7");
        etcd.put(b"disks/7", v1.as_slice()).await.unwrap();
        etcd.put(b"disks/8", b"garbage".as_slice()).await.unwrap();
        let err = convert_disk_records(&etcd, false).await.expect_err("converted around garbage");
        assert!(format!("{err:#}").contains("disks/8"), "{err:#}");
        assert_eq!(etcd.get(b"disks/7").await.unwrap().kvs[0].value, v1, "wrote before refusing");
    });
}
