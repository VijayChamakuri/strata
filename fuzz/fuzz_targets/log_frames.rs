#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use strata_core::Disk;
use strata_log::{Log, LogConfig, segment_name};
use strata_sim::SimDisk;

fuzz_target!(|data: &[u8]| {
    let mut disk = SimDisk::default();
    disk.append(&segment_name(0), data).unwrap();
    let Ok(mut log) = Log::open(disk, LogConfig::default()) else {
        return;
    };
    let records = log.read(0, usize::MAX).unwrap();
    assert!(records.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert!(records.last().is_none_or(|(offset, _)| *offset < log.next_offset()));
    log.append(b"after").unwrap();
    let reopened = Log::open(log.into_disk(), LogConfig::default()).unwrap();
    let mut expected = records;
    expected.push((reopened.next_offset() - 1, b"after".to_vec()));
    assert_eq!(reopened.read(0, usize::MAX).unwrap(), expected);
});
