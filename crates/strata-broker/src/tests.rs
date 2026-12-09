use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::RngSeed;
use strata_proto::v1::{Heartbeat, LeaveGroup, Put};
use strata_sim::{DiskFaults, SimDisk};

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
        tombstone_ms: 100,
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

fn join(member: &str, topics: &[&str], timeout: u64, now: u64) -> Vec<u8> {
    let join = JoinGroup {
        group: "g".to_string(),
        member: member.to_string(),
        topics: topics.iter().map(|t| t.to_string()).collect(),
        session_timeout_ms: timeout,
    };
    command(Op::JoinGroup(join), now)
}

fn heartbeat(member: &str, now: u64) -> Vec<u8> {
    let beat = Heartbeat {
        group: "g".to_string(),
        member: member.to_string(),
    };
    command(Op::Heartbeat(beat), now)
}

fn leave(member: &str) -> Vec<u8> {
    let leave = LeaveGroup {
        group: "g".to_string(),
        member: member.to_string(),
    };
    command(Op::LeaveGroup(leave), 0)
}

fn commit(member: &str, generation: u64, partition: u32, offset: u64) -> Vec<u8> {
    let commit = CommitOffset {
        group: "g".to_string(),
        generation,
        member: member.to_string(),
        topic: "t".to_string(),
        partition,
        offset,
    };
    command(Op::CommitOffset(commit), 0)
}

fn owned(reply: &Reply) -> Vec<(String, u32)> {
    reply
        .assignment
        .iter()
        .map(|a| (a.topic.clone(), a.partition))
        .collect()
}

fn committed(machine: &Machine<SimDisk>, partition: u32) -> Option<u64> {
    let fetch = FetchOffset {
        group: "g".to_string(),
        topic: "t".to_string(),
        partition,
    };
    let reply = machine.fetch_offset(&fetch);
    reply.found.then_some(reply.offset)
}

#[test]
fn joins_bump_the_generation_and_assign_ranges_in_member_order() {
    let mut machine = machine(&SimDisk::default());
    let replies = apply_all(
        &mut machine,
        &[
            create("t", 5, false),
            create("u", 2, true),
            join("b", &["t"], 1000, 0),
            join("c", &["t", "u"], 1000, 0),
            join("a", &["t"], 1000, 0),
            join("a", &["t"], 1000, 0),
            heartbeat("c", 0),
            join("x", &["missing"], 1000, 0),
        ],
    );
    let generations: Vec<u64> = replies[2..6].iter().map(|r| r.generation).collect();
    assert_eq!(generations, [1, 2, 3, 3]);
    let t = |p: u32| ("t".to_string(), p);
    assert_eq!(owned(&replies[5]), [t(0), t(1)]);
    assert_eq!(owned(&replies[6]), [t(4), ("u".into(), 0), ("u".into(), 1)]);
    assert_eq!(replies[7].error, "unknown topic");
}

#[test]
fn stale_generation_and_non_owner_commits_are_rejected() {
    let mut machine = machine(&SimDisk::default());
    let replies = apply_all(
        &mut machine,
        &[
            create("t", 2, false),
            join("a", &["t"], 1000, 0),
            commit("a", 1, 1, 7),
            join("b", &["t"], 1000, 0),
            commit("a", 1, 0, 9),
            commit("a", 2, 1, 9),
            commit("b", 2, 1, 8),
        ],
    );
    let errors: Vec<&str> = replies[2..].iter().map(|r| r.error.as_str()).collect();
    assert_eq!(
        errors,
        ["", "", "stale generation", "not the partition owner", ""]
    );
    assert_eq!(
        (committed(&machine, 0), committed(&machine, 1)),
        (None, Some(8))
    );
}

#[test]
fn missed_heartbeats_expire_a_member_and_bump_the_generation() {
    let mut machine = machine(&SimDisk::default());
    let replies = apply_all(
        &mut machine,
        &[
            create("t", 2, false),
            join("a", &["t"], 100, 0),
            join("b", &["t"], 1000, 0),
            heartbeat("a", 100),
            heartbeat("b", 201),
            heartbeat("a", 202),
            leave("b"),
            leave("b"),
        ],
    );
    assert_eq!(replies[3].generation, 2);
    assert_eq!(replies[4].generation, 3);
    assert_eq!(owned(&replies[4]), [("t".into(), 0), ("t".into(), 1)]);
    assert_eq!(replies[5].error, "unknown member");
    assert_eq!(machine.generation("g"), 4);
    assert_eq!(replies[7].error, "unknown member");
}

#[test]
fn group_state_survives_snapshot_and_restore() {
    let disk = SimDisk::default();
    let mut first = machine(&disk);
    apply_all(
        &mut first,
        &[
            create("t", 2, false),
            join("a", &["t"], 100, 0),
            commit("a", 1, 1, 4),
        ],
    );
    let snapshot = first.snapshot().unwrap();
    let mut restored = machine(&disk);
    restored.restore(&snapshot).unwrap();
    assert_eq!(restored.state(), snapshot);
    assert_eq!(committed(&restored, 1), Some(4));
}

#[test]
fn compaction_drops_superseded_records_and_expired_tombstones_only_in_compact_topics() {
    let mut machine = machine(&SimDisk::default());
    let mut entries = vec![create("s", 1, true), create("t", 1, false)];
    for topic in ["s", "t"] {
        entries.extend([
            produce(topic, Some(0), "a", &["1", "2", "3", "4"]),
            produce(topic, Some(0), "b", &["x", ""]),
            produce(topic, Some(0), "a", &["5"]),
            produce(topic, Some(0), "c", &["1", "2"]),
            produce(topic, Some(0), "e", &["1", "2"]),
        ]);
    }
    apply_all(&mut machine, &entries);
    machine.compact(5).unwrap();
    let offsets = |m: &Machine<SimDisk>, topic| -> Vec<u64> {
        contents(m, topic, 0)
            .iter()
            .map(|(offset, _)| *offset)
            .collect()
    };
    assert_eq!(offsets(&machine, "s"), [5, 6, 8, 9, 10]);
    assert_eq!(offsets(&machine, "t"), (0..11).collect::<Vec<_>>());
    machine.compact(105).unwrap();
    assert_eq!(offsets(&machine, "s"), [6, 8, 9, 10]);
    let reply = machine
        .apply(13, &produce("s", Some(0), "d", &["1"]))
        .unwrap();
    assert_eq!(reply.offset, 11);
}

#[test]
fn power_cut_while_installing_a_shipped_snapshot_is_repaired_on_restart() {
    let mut leader = machine(&SimDisk::default());
    let batch = produce("t", Some(0), "k", &["a", "b", "c", "d", "e", "f", "g"]);
    apply_all(&mut leader, &[create("t", 1, false), batch]);
    let snapshot = leader.snapshot().unwrap();
    let shipped = leader.ship(&snapshot).unwrap();
    leader
        .apply(3, &produce("t", Some(0), "k", &["h"]))
        .unwrap();
    let faults = DiskFaults {
        torn_writes: true,
        fsync_lie_per_mille: 0,
    };
    let mut cut = 0;
    for ops in 0..8 {
        let mut disk = SimDisk::with_faults(ops, faults);
        let mut follower = machine(&disk);
        disk.fail_after(ops);
        cut += u32::from(follower.restore(&shipped).is_err());
        disk.crash();
        let mut follower = machine(&disk);
        follower.restore(&shipped).unwrap();
        follower
            .apply(3, &produce("t", Some(0), "k", &["h"]))
            .unwrap();
        assert_eq!(
            contents(&follower, "t", 0),
            contents(&leader, "t", 0),
            "{ops}"
        );
        assert_eq!(follower.state(), leader.state());
    }
    assert!(cut > 0);
}

#[derive(Debug, Clone)]
enum Action {
    Put(u64, u64, u8, u8),
    Create(usize),
    Produce(usize, Option<u32>, u8, Vec<bool>),
    Join(u8, u64),
    Heartbeat(u8),
    Leave(u8),
    Commit(u8, u32, u64, bool),
}

const TOPICS: [(&str, u32, bool); 2] = [("t", 2, false), ("s", 2, true)];

fn action() -> impl Strategy<Value = Action> {
    let tombstones = proptest::collection::vec(any::<bool>(), 1..4);
    prop_oneof![
        (1u64..3, 1u64..5, 0u8..3, 0u8..3).prop_map(|(c, o, k, v)| Action::Put(c, o, k, v)),
        (0usize..2).prop_map(Action::Create),
        (0usize..2, proptest::option::of(0u32..2), 0u8..3, tombstones)
            .prop_map(|(t, p, k, values)| Action::Produce(t, p, k, values)),
        (0u8..3, 20u64..200).prop_map(|(m, timeout)| Action::Join(m, timeout)),
        (0u8..3).prop_map(Action::Heartbeat),
        (0u8..3).prop_map(Action::Leave),
        (0u8..3, 0u32..2, 0u64..20, any::<bool>())
            .prop_map(|(m, p, o, current)| Action::Commit(m, p, o, current)),
    ]
}

fn entry(action: &Action, leader: &Machine<SimDisk>, now: u64) -> Vec<u8> {
    let member = |m: &u8| format!("m{m}");
    let op = match action {
        Action::Put(client_id, op_id, key, value) => {
            let put = Put {
                key: vec![*key],
                value: vec![*value],
            };
            let command = Command {
                client_id: *client_id,
                op_id: *op_id,
                op: Some(Op::Put(put)),
                now_ms: now,
            };
            return command.encode_to_vec();
        }
        Action::Create(t) => {
            let (name, partitions, compact) = TOPICS[*t];
            return create(name, partitions, compact);
        }
        Action::Produce(t, partition, key, tombstones) => Op::Produce(Produce {
            topic: TOPICS[*t].0.to_string(),
            partition: *partition,
            key: vec![*key],
            values: tombstones
                .iter()
                .map(|&t| if t { Vec::new() } else { b"v".to_vec() })
                .collect(),
        }),
        Action::Join(m, timeout) => Op::JoinGroup(JoinGroup {
            group: "g".to_string(),
            member: member(m),
            topics: TOPICS.iter().map(|t| t.0.to_string()).collect(),
            session_timeout_ms: *timeout,
        }),
        Action::Heartbeat(m) => Op::Heartbeat(Heartbeat {
            group: "g".to_string(),
            member: member(m),
        }),
        Action::Leave(m) => Op::LeaveGroup(LeaveGroup {
            group: "g".to_string(),
            member: member(m),
        }),
        Action::Commit(m, partition, offset, current) => Op::CommitOffset(CommitOffset {
            group: "g".to_string(),
            generation: if *current { leader.generation("g") } else { 0 },
            member: member(m),
            topic: "t".to_string(),
            partition: *partition,
            offset: *offset,
        }),
    };
    command(op, now)
}

fn fetch_everything(machine: &Machine<SimDisk>) -> Vec<Reply> {
    let mut replies = Vec::new();
    for (topic, partitions, _) in TOPICS {
        for partition in 0..partitions {
            let fetch = Fetch {
                topic: topic.to_string(),
                partition,
                offset: 0,
                max: u32::MAX,
            };
            replies.push(machine.fetch(&fetch).unwrap());
            let committed = FetchOffset {
                group: "g".to_string(),
                topic: topic.to_string(),
                partition,
            };
            replies.push(machine.fetch_offset(&committed));
        }
    }
    replies
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(3),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn kv_and_broker_state_round_trip_through_a_shipped_snapshot(
        actions in proptest::collection::vec(action(), 0..40),
        split in any::<Index>(),
        lag in any::<Index>(),
    ) {
        let mut leader = machine(&SimDisk::default());
        let mut follower = machine(&SimDisk::default());
        let split = split.index(actions.len() + 1);
        let lag = lag.index(split + 1);
        for (i, action) in actions.iter().enumerate() {
            if i == split {
                let snapshot = leader.snapshot().unwrap();
                follower.restore(&leader.ship(&snapshot).unwrap()).unwrap();
                prop_assert_eq!(follower.state(), snapshot);
            }
            let (index, now) = (i as u64 + 1, 10 * i as u64);
            let entry = entry(action, &leader, now);
            leader.apply(index, &entry).unwrap();
            if i < lag || i >= split {
                follower.apply(index, &entry).unwrap();
            }
        }
        if split == actions.len() {
            let snapshot = leader.snapshot().unwrap();
            follower.restore(&leader.ship(&snapshot).unwrap()).unwrap();
        }
        prop_assert_eq!(follower.state(), leader.state());
        prop_assert_eq!(fetch_everything(&follower), fetch_everything(&leader));
    }
}
