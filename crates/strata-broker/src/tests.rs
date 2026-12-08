use strata_proto::v1::Put;
use strata_sim::SimDisk;

use super::*;

fn command(op: Op, now_ms: u64) -> Vec<u8> {
    Command {
        client_id: 1,
        op_id: 1,
        op: Some(op),
        now_ms,
    }
    .encode_to_vec()
}

fn create(name: &str, partitions: u32, compact: bool) -> Vec<u8> {
    let create = CreateTopic {
        name: name.to_string(),
        partitions,
        compact,
    };
    command(Op::CreateTopic(create), 0)
}

fn produce(topic: &str, partition: Option<u32>, key: &str, values: &[&str]) -> Vec<u8> {
    let produce = Produce {
        topic: topic.to_string(),
        partition,
        key: key.into(),
        values: values.iter().map(|v| v.as_bytes().to_vec()).collect(),
    };
    command(Op::Produce(produce), 5)
}

fn machine(disk: &SimDisk) -> Machine<SimDisk> {
    let config = BrokerConfig {
        log: LogConfig {
            segment_bytes: 128,
            ..LogConfig::default()
        },
    };
    Machine::new(disk.scoped("topics").unwrap(), config)
}

fn apply_all(machine: &mut Machine<SimDisk>, entries: &[Vec<u8>]) -> Vec<Reply> {
    (1..)
        .zip(entries)
        .map(|(index, entry)| machine.apply(index, entry).unwrap())
        .collect()
}

fn contents(machine: &Machine<SimDisk>, topic: &str, partition: u32) -> Vec<(u64, String)> {
    let fetch = Fetch {
        topic: topic.to_string(),
        partition,
        offset: 0,
        max: 1000,
    };
    machine
        .fetch(&fetch)
        .unwrap()
        .records
        .into_iter()
        .map(|r| (r.offset, String::from_utf8(r.value).unwrap()))
        .collect()
}

fn values(offsets: std::ops::Range<u64>, names: &[&str]) -> Vec<(u64, String)> {
    offsets.zip(names.iter().map(|n| n.to_string())).collect()
}

#[test]
fn create_topic_validates_names_and_partitions_and_refuses_duplicates() {
    let disk = SimDisk::default();
    let mut machine = machine(&disk);
    let replies = apply_all(
        &mut machine,
        &[
            create("orders", 3, false),
            create("orders", 3, false),
            create("../etc", 1, false),
            create("empty", 0, false),
        ],
    );
    let errors: Vec<&str> = replies.iter().map(|r| r.error.as_str()).collect();
    assert_eq!(errors[0], "");
    assert_eq!(errors[1], "topic exists");
    assert!(!errors[2].is_empty() && !errors[3].is_empty());
}

#[test]
fn keyed_produce_picks_a_stable_partition_and_offsets_are_dense() {
    let disk = SimDisk::default();
    let mut machine = machine(&disk);
    let replies = apply_all(
        &mut machine,
        &[
            create("orders", 3, false),
            produce("orders", None, "user-7", &["a", "b"]),
            produce("orders", None, "user-7", &["c"]),
            produce("orders", Some(0), "", &["x"]),
            produce("orders", Some(3), "", &["x"]),
            produce("missing", None, "k", &["x"]),
        ],
    );
    let keyed = crc32c::crc32c(b"user-7") % 3;
    assert_eq!((replies[1].partition, replies[1].offset), (keyed, 0));
    assert_eq!((replies[2].partition, replies[2].offset), (keyed, 2));
    assert_eq!(
        contents(&machine, "orders", keyed),
        values(0..3, &["a", "b", "c"])
    );
    assert_eq!(replies[3].partition, 0);
    assert_eq!(replies[4].error, "unknown partition");
    assert_eq!(replies[5].error, "unknown topic");
}

#[test]
fn replaying_the_raft_log_never_appends_a_record_twice() {
    let disk = SimDisk::default();
    let entries = [
        create("t", 1, false),
        produce("t", Some(0), "k", &["a", "b"]),
        produce("t", Some(0), "k", &["c"]),
        produce("t", Some(0), "k", &["d", "e", "f"]),
    ];
    let mut first = machine(&disk);
    apply_all(&mut first, &entries[..2]);
    let snapshot = first.snapshot().unwrap();
    first.apply(3, &entries[2]).unwrap();
    first.apply(4, &entries[3]).unwrap();
    let expected = values(0..6, &["a", "b", "c", "d", "e", "f"]);
    assert_eq!(contents(&first, "t", 0), expected);

    let mut replayed = machine(&disk);
    apply_all(&mut replayed, &entries);
    assert_eq!(contents(&replayed, "t", 0), expected);

    let mut disk = disk;
    disk.crash();
    let mut restored = machine(&disk);
    restored.restore(&snapshot).unwrap();
    restored.apply(3, &entries[2]).unwrap();
    restored.apply(4, &entries[3]).unwrap();
    assert_eq!(contents(&restored, "t", 0), expected);
    assert_eq!(restored.state(), first.state());
}

#[test]
fn power_cut_in_the_middle_of_a_batch_is_repaired_by_replay() {
    let mut disk = SimDisk::default();
    let entries = [
        create("t", 1, false),
        produce("t", Some(0), "k", &["a", "b", "c", "d"]),
    ];
    let mut first = machine(&disk);
    first.apply(1, &entries[0]).unwrap();
    disk.fail_after(2);
    assert!(first.apply(2, &entries[1]).is_err());
    disk.crash();
    let mut replayed = machine(&disk);
    apply_all(&mut replayed, &entries);
    assert_eq!(
        contents(&replayed, "t", 0),
        values(0..4, &["a", "b", "c", "d"])
    );
}

#[test]
fn shipped_snapshot_carries_partition_data_to_an_empty_node() {
    let disk = SimDisk::default();
    let mut leader = machine(&disk);
    let put = Put {
        key: b"color".to_vec(),
        value: b"blue".to_vec(),
    };
    apply_all(
        &mut leader,
        &[
            create("t", 2, false),
            produce("t", Some(1), "k", &["a", "b"]),
            command(Op::Put(put), 0),
        ],
    );
    let snapshot = leader.snapshot().unwrap();
    leader
        .apply(4, &produce("t", Some(1), "k", &["later"]))
        .unwrap();
    let shipped = leader.ship(&snapshot).unwrap();
    assert!(shipped.len() > snapshot.len());

    let mut follower = machine(&SimDisk::default());
    follower.restore(&shipped).unwrap();
    assert_eq!(follower.state(), snapshot);
    assert_eq!(contents(&follower, "t", 1), values(0..2, &["a", "b"]));
    assert_eq!(follower.kv().get(b"color"), Some(&b"blue".to_vec()));
    follower
        .apply(4, &produce("t", Some(1), "k", &["later"]))
        .unwrap();
    assert_eq!(follower.state(), leader.state());
    assert_eq!(contents(&follower, "t", 1), contents(&leader, "t", 1));
}
