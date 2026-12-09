use std::io;

use strata_core::Disk;
use strata_log::{FsyncPolicy, Log, LogConfig, segment_name};
use strata_sim::{DiskFaults, SimDisk};

fn config(fsync: FsyncPolicy) -> LogConfig {
    LogConfig {
        segment_bytes: 64,
        fsync,
    }
}

fn value(i: u64) -> Vec<u8> {
    format!("value-{i}").into_bytes()
}

fn read_all(log: &Log<SimDisk>) -> Vec<(u64, Vec<u8>)> {
    log.read(0, usize::MAX).unwrap()
}

fn frame(offset: u64, payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() as u32).to_le_bytes();
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len), &offset.to_le_bytes());
    let crc = crc32c::crc32c_append(crc, payload);
    let mut frame = len.to_vec();
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&offset.to_le_bytes());
    frame.extend_from_slice(payload);
    frame
}

fn log_with(records: u64, fsync: FsyncPolicy) -> Log<SimDisk> {
    let mut log = Log::open(SimDisk::default(), config(fsync)).unwrap();
    for i in 0..records {
        assert_eq!(log.append(&value(i)).unwrap(), i);
    }
    log
}

#[test]
fn round_trip_across_segment_rolls() {
    let disk = log_with(20, FsyncPolicy::Always).into_disk();
    let segments = disk.list().unwrap();
    assert!(segments.len() >= 5, "{segments:?}");
    assert_eq!(segments[0], segment_name(0));

    let log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
    let expected: Vec<_> = (0..20).map(|i| (i, value(i))).collect();
    assert_eq!(read_all(&log), expected);
    assert_eq!(log.read(7, 3).unwrap(), expected[7..10]);
    assert_eq!(log.read(18, 10).unwrap(), expected[18..]);
    assert!(log.read(20, 10).unwrap().is_empty());
    assert!(log.read(u64::MAX, 10).unwrap().is_empty());
    assert!(log.read(3, 0).unwrap().is_empty());
}

#[test]
fn oversized_record_gets_its_own_segment() {
    let mut log = log_with(1, FsyncPolicy::Always);
    let big = vec![7; 200];
    assert_eq!(log.append(&big).unwrap(), 1);
    assert_eq!(log.append(b"after").unwrap(), 2);
    assert_eq!(log.read(1, 1).unwrap(), vec![(1, big)]);
    let disk = log.into_disk();
    assert_eq!(
        disk.list().unwrap(),
        vec![segment_name(0), segment_name(1), segment_name(2)]
    );
}

#[test]
fn crash_after_every_acknowledged_append_loses_nothing() {
    for k in 0..=20 {
        let mut disk = log_with(k, FsyncPolicy::Always).into_disk();
        disk.crash();
        let mut log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        let expected: Vec<_> = (0..k).map(|i| (i, value(i))).collect();
        assert_eq!(read_all(&log), expected, "crash after {k} appends");
        assert_eq!(log.append(b"next").unwrap(), k);
    }
}

#[test]
fn crash_with_fsync_never_recovers_a_prefix() {
    let synced = log_with(9, FsyncPolicy::Always).into_disk();
    let mut log = Log::open(synced, config(FsyncPolicy::Never)).unwrap();
    for i in 9..30 {
        assert_eq!(log.append(&value(i)).unwrap(), i);
    }
    let mut disk = log.into_disk();
    disk.crash();
    let mut log = Log::open(disk, config(FsyncPolicy::Never)).unwrap();
    let recovered = read_all(&log);
    assert!(recovered.len() >= 9);
    let written: Vec<_> = (0..30).map(|i| (i, value(i))).collect();
    assert_eq!(recovered, written[..recovered.len()]);
    assert_eq!(log.append(b"next").unwrap(), recovered.len() as u64);
}

#[test]
fn torn_tail_of_last_segment_is_truncated() {
    let partial = frame(10, b"partial-record")[..19].to_vec();
    let mut bad_crc = frame(10, b"bad-crc");
    *bad_crc.last_mut().unwrap() ^= 0xFF;
    for tail in [partial, bad_crc, vec![1, 2, 3]] {
        let mut disk = log_with(10, FsyncPolicy::Always).into_disk();
        let last = disk.list().unwrap().pop().unwrap();
        disk.append(&last, &tail).unwrap();
        let mut log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        assert_eq!(
            read_all(&log),
            (0..10).map(|i| (i, value(i))).collect::<Vec<_>>()
        );
        assert_eq!(log.append(b"next").unwrap(), 10);
        assert_eq!(log.read(10, 1).unwrap(), vec![(10, b"next".to_vec())]);
    }
}

#[test]
fn zero_filled_tail_is_truncated() {
    for zeros in [8, 13, 4096] {
        let mut disk = log_with(10, FsyncPolicy::Always).into_disk();
        let last = disk.list().unwrap().pop().unwrap();
        disk.append(&last, &vec![0; zeros]).unwrap();
        let mut log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        assert_eq!(
            read_all(&log),
            (0..10).map(|i| (i, value(i))).collect::<Vec<_>>(),
            "{zeros} zero bytes"
        );
        assert_eq!(log.append(b"next").unwrap(), 10);
    }
}

#[test]
fn crash_during_an_unsynced_batch_recovers_a_prefix() {
    for seed in 0..200 {
        let faults = DiskFaults {
            torn_writes: true,
            fsync_lie_per_mille: 0,
        };
        let config = LogConfig {
            segment_bytes: 4096,
            fsync: FsyncPolicy::Never,
        };
        let mut log = Log::open(SimDisk::with_faults(seed, faults), config).unwrap();
        log.append(&value(0)).unwrap();
        log.sync().unwrap();
        for i in 1..6 {
            log.append(&value(i)).unwrap();
        }
        let mut disk = log.into_disk();
        disk.crash();
        let log = Log::open(disk, config).unwrap();
        let recovered = read_all(&log);
        let written: Vec<_> = (0..6).map(|i| (i, value(i))).collect();
        assert!(!recovered.is_empty(), "seed {seed}");
        assert_eq!(recovered, written[..recovered.len()], "seed {seed}");
    }
}

#[test]
fn reopening_without_a_crash_still_syncs_what_the_old_handle_left_unsynced() {
    let log = log_with(5, FsyncPolicy::Never);
    let mut log = Log::open(log.into_disk(), config(FsyncPolicy::Never)).unwrap();
    for i in 5..10 {
        log.append(&value(i)).unwrap();
    }
    log.sync().unwrap();
    let mut disk = log.into_disk();
    disk.crash();
    let log = Log::open(disk, config(FsyncPolicy::Never)).unwrap();
    assert_eq!(
        read_all(&log),
        (0..10).map(|i| (i, value(i))).collect::<Vec<_>>()
    );
}

#[test]
fn corrupt_record_before_the_tail_is_an_error() {
    let mut disk = log_with(10, FsyncPolicy::Always).into_disk();
    let last = disk.list().unwrap().pop().unwrap();
    let mut bad_crc = frame(10, b"bad-crc");
    *bad_crc.last_mut().unwrap() ^= 0xFF;
    disk.append(&last, &bad_crc).unwrap();
    disk.append(&last, &frame(11, b"valid-after")).unwrap();
    let err = Log::open(disk, config(FsyncPolicy::Always)).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn corruption_in_an_earlier_segment_is_an_error() {
    let mut disk = log_with(10, FsyncPolicy::Always).into_disk();
    let first = segment_name(0);
    let len = disk.len(&first).unwrap();
    disk.truncate(&first, len - 1).unwrap();
    let err = Log::open(disk, config(FsyncPolicy::Always)).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn offset_at_or_below_its_predecessor_is_an_error() {
    let mut disk = log_with(10, FsyncPolicy::Always).into_disk();
    let last = disk.list().unwrap().pop().unwrap();
    disk.append(&last, &frame(4, b"again")).unwrap();
    disk.append(&last, &frame(10, b"after")).unwrap();
    let err = Log::open(disk, config(FsyncPolicy::Always)).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn a_record_at_the_largest_offset_is_refused_as_corrupt() {
    let mut disk = SimDisk::default();
    disk.append(&segment_name(0), &frame(u64::MAX, b"x"))
        .unwrap();
    let err = Log::open(disk, config(FsyncPolicy::Always)).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn explicit_offsets_keep_their_gaps_across_reopen() {
    let mut log = Log::open(SimDisk::default(), config(FsyncPolicy::Always)).unwrap();
    for offset in [3, 4, 9, 20, 21, 40] {
        log.append_at(offset, &value(offset)).unwrap();
    }
    let log = Log::open(log.into_disk(), config(FsyncPolicy::Always)).unwrap();
    assert_eq!((log.first_offset(), log.next_offset()), (3, 41));
    assert_eq!(
        log.read(5, 2).unwrap(),
        vec![(9, value(9)), (20, value(20))]
    );
}

#[test]
fn sync_makes_unsynced_appends_in_every_segment_durable() {
    let mut log = log_with(20, FsyncPolicy::Never);
    log.sync().unwrap();
    let mut disk = log.into_disk();
    disk.crash();
    let log = Log::open(disk, config(FsyncPolicy::Never)).unwrap();
    assert_eq!(read_all(&log).len(), 20);
}

#[test]
fn fsync_policy_parses() {
    assert_eq!("always".parse(), Ok(FsyncPolicy::Always));
    assert_eq!("never".parse(), Ok(FsyncPolicy::Never));
    assert!("sometimes".parse::<FsyncPolicy>().is_err());
}

#[test]
fn truncate_after_removes_the_tail_across_segments() {
    for cut in [0, 1, 7, 13, 19] {
        let mut log = log_with(20, FsyncPolicy::Always);
        log.truncate_after(cut).unwrap();
        let kept: Vec<_> = (0..cut).map(|i| (i, value(i))).collect();
        assert_eq!(read_all(&log), kept, "cut at {cut}");
        assert_eq!(log.append(b"next").unwrap(), cut);
        let log = Log::open(log.into_disk(), config(FsyncPolicy::Always)).unwrap();
        assert_eq!(log.read(0, cut as usize).unwrap(), kept);
        assert_eq!(log.read(cut, 1).unwrap(), vec![(cut, b"next".to_vec())]);
    }
}

#[test]
fn truncate_after_past_the_end_is_a_no_op() {
    let mut log = log_with(5, FsyncPolicy::Always);
    log.truncate_after(5).unwrap();
    log.truncate_after(u64::MAX).unwrap();
    assert_eq!(read_all(&log).len(), 5);
}

#[test]
fn truncate_after_survives_a_crash() {
    for cut in [0, 6, 11] {
        let mut log = log_with(20, FsyncPolicy::Always);
        log.truncate_after(cut).unwrap();
        let mut disk = log.into_disk();
        disk.crash();
        let mut log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        assert_eq!(
            read_all(&log),
            (0..cut).map(|i| (i, value(i))).collect::<Vec<_>>()
        );
        assert_eq!(log.append(b"next").unwrap(), cut);
    }
}

#[test]
fn truncate_before_removes_only_whole_segments_below_the_offset() {
    for cut in [0, 1, 7, 13, 19] {
        let mut log = log_with(20, FsyncPolicy::Always);
        log.truncate_before(cut).unwrap();
        let base = log.first_offset();
        assert!(base <= cut, "cut {cut} base {base}");
        let kept: Vec<_> = (base..20).map(|i| (i, value(i))).collect();
        assert_eq!(read_all(&log), kept);
        assert_eq!(log.append(b"next").unwrap(), 20);
        let mut disk = log.into_disk();
        assert_eq!(disk.list().unwrap()[0], segment_name(base));
        disk.crash();
        let log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        assert_eq!(log.first_offset(), base);
        assert_eq!(log.read(base, 100).unwrap().len() as u64, 21 - base);
        assert_eq!(log.read(20, 1).unwrap(), vec![(20, b"next".to_vec())]);
    }
}

#[test]
fn truncate_before_past_the_end_keeps_the_next_offset() {
    let mut log = log_with(20, FsyncPolicy::Always);
    log.truncate_before(20).unwrap();
    assert_eq!((log.first_offset(), log.next_offset()), (20, 20));
    assert!(read_all(&log).is_empty());
    assert_eq!(log.append(b"next").unwrap(), 20);
    let log = Log::open(log.into_disk(), config(FsyncPolicy::Always)).unwrap();
    assert_eq!(read_all(&log), vec![(20, b"next".to_vec())]);
}

#[test]
fn reset_starts_an_empty_log_at_a_new_base() {
    let mut log = log_with(20, FsyncPolicy::Always);
    log.reset(100).unwrap();
    assert!(read_all(&log).is_empty());
    assert_eq!(log.append(b"x").unwrap(), 100);
    let log = Log::open(log.into_disk(), config(FsyncPolicy::Always)).unwrap();
    assert_eq!((log.first_offset(), log.next_offset()), (100, 101));
    assert_eq!(read_all(&log), vec![(100, b"x".to_vec())]);
}

fn keyed(records: &[(&str, &str)]) -> Log<SimDisk> {
    let mut log = Log::open(SimDisk::default(), config(FsyncPolicy::Always)).unwrap();
    for (key, value) in records {
        log.append(format!("{key}={value}").as_bytes()).unwrap();
    }
    log
}

fn classify(expired: bool) -> impl FnMut(&[u8]) -> (Vec<u8>, bool) {
    move |payload| {
        let text = String::from_utf8(payload.to_vec()).unwrap();
        let (key, value) = text.split_once('=').unwrap();
        (key.as_bytes().to_vec(), expired && value.is_empty())
    }
}

fn texts(log: &Log<SimDisk>) -> Vec<(u64, String)> {
    read_all(log)
        .into_iter()
        .map(|(offset, payload)| (offset, String::from_utf8(payload).unwrap()))
        .collect()
}

const UPDATES: [(&str, &str); 12] = [
    ("a", "1"),
    ("b", "1"),
    ("a", "2"),
    ("c", "1"),
    ("b", ""),
    ("a", "3"),
    ("d", "1"),
    ("c", "2"),
    ("e", "1"),
    ("e", "2"),
    ("e", "3"),
    ("e", "4"),
];

fn record(offset: u64, text: &str) -> (u64, String) {
    (offset, text.to_string())
}

#[test]
fn compaction_keeps_the_newest_record_per_key_at_its_offset_in_closed_segments() {
    let mut log = keyed(&UPDATES);
    log.compact(classify(false)).unwrap();
    let expected = vec![
        record(4, "b="),
        record(5, "a=3"),
        record(6, "d=1"),
        record(7, "c=2"),
        record(9, "e=2"),
        record(10, "e=3"),
        record(11, "e=4"),
    ];
    assert_eq!(texts(&log), expected);
    let mut log = Log::open(log.into_disk(), config(FsyncPolicy::Always)).unwrap();
    assert_eq!(texts(&log), expected);
    assert_eq!(log.append(b"f=1").unwrap(), 12);
}

#[test]
fn tombstones_stay_until_the_caller_says_their_delay_passed() {
    let mut log = keyed(&UPDATES);
    log.compact(classify(false)).unwrap();
    assert!(texts(&log).contains(&record(4, "b=")));
    log.compact(classify(true)).unwrap();
    assert!(!texts(&log).contains(&record(4, "b=")));
}

#[test]
fn power_cut_at_any_step_of_compaction_leaves_the_old_or_the_new_segment() {
    let original = texts(&keyed(&UPDATES));
    let mut compacted = keyed(&UPDATES);
    compacted.compact(classify(false)).unwrap();
    let compacted = texts(&compacted);
    let mut synced_but_not_swapped = 0;
    for ops in 0..12 {
        let mut log = keyed(&UPDATES);
        log.disk_mut().fail_after(ops);
        let _ = log.compact(classify(false));
        let mut disk = log.into_disk();
        disk.crash();
        let names = disk.list().unwrap();
        synced_but_not_swapped += names.iter().filter(|n| n.ends_with(".compact")).count();
        let log = Log::open(disk, config(FsyncPolicy::Always)).unwrap();
        let recovered = texts(&log);
        assert!(
            recovered.iter().all(|r| original.contains(r)),
            "cut after {ops} ops"
        );
        assert!(
            compacted.iter().all(|r| recovered.contains(r)),
            "cut after {ops} ops"
        );
        let disk = log.into_disk();
        assert!(
            disk.list()
                .unwrap()
                .iter()
                .all(|n| !n.ends_with(".compact"))
        );
    }
    assert!(synced_but_not_swapped > 0);
}
