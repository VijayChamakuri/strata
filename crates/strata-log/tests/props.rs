use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{Config, RngSeed};
use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_sim::{DiskFaults, SimDisk};

fn config() -> Config {
    Config {
        cases: 256,
        rng_seed: RngSeed::Fixed(5),
        failure_persistence: None,
        ..Config::default()
    }
}

fn numbered(payloads: &[Vec<u8>]) -> Vec<(u64, Vec<u8>)> {
    (0..).zip(payloads.iter().cloned()).collect()
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn frames_round_trip_across_segments_and_reopen(
        payloads in vec(vec(any::<u8>(), 0..300), 0..40),
        segment_bytes in 32u64..1024,
    ) {
        let config = LogConfig { segment_bytes, fsync: FsyncPolicy::Always };
        let mut log = Log::open(SimDisk::default(), config).unwrap();
        for payload in &payloads {
            log.append(payload).unwrap();
        }
        prop_assert_eq!(log.read(0, usize::MAX).unwrap(), numbered(&payloads));
        let log = Log::open(log.into_disk(), config).unwrap();
        prop_assert_eq!(log.read(0, usize::MAX).unwrap(), numbered(&payloads));
    }

    #[test]
    fn a_torn_tail_recovers_a_prefix_holding_every_synced_record(
        payloads in vec(vec(any::<u8>(), 0..200), 1..40),
        synced in any::<Index>(),
        seed in any::<u64>(),
        segment_bytes in 64u64..2048,
    ) {
        let faults = DiskFaults { torn_writes: true, fsync_lie_per_mille: 0 };
        let config = LogConfig { segment_bytes, fsync: FsyncPolicy::Never };
        let mut log = Log::open(SimDisk::with_faults(seed, faults), config).unwrap();
        let synced = synced.index(payloads.len() + 1);
        for (i, payload) in payloads.iter().enumerate() {
            if i == synced {
                log.sync().unwrap();
            }
            log.append(payload).unwrap();
        }
        if synced == payloads.len() {
            log.sync().unwrap();
        }
        let mut disk = log.into_disk();
        disk.crash();
        let recovered = Log::open(disk, config).unwrap().read(0, usize::MAX).unwrap();
        prop_assert!(recovered.len() >= synced);
        prop_assert_eq!(&recovered[..], &numbered(&payloads)[..recovered.len()]);
    }
}
