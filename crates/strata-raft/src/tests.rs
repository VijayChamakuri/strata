use strata_sim::SimDisk;

use super::*;

fn voters(ids: &[NodeId]) -> Vec<Member> {
    ids.iter()
        .map(|&id| Member {
            id,
            addr: String::new(),
        })
        .collect()
}

fn open(id: NodeId, disk: SimDisk) -> Raft<SimDisk> {
    Raft::open(id, voters(&[1, 2, 3]), disk, RaftConfig::default()).unwrap()
}

fn message(from: NodeId, message: Message) -> Input {
    Input::Message {
        from,
        message: RaftMessage {
            message: Some(message),
        },
    }
}

fn append(
    term: u64,
    leader: NodeId,
    prev: (u64, u64),
    entries: &[(u64, &str)],
    commit: u64,
) -> Input {
    let entries = entries
        .iter()
        .map(|&(term, data)| Entry {
            term,
            data: data.as_bytes().to_vec(),
            config: false,
        })
        .collect();
    message(
        leader,
        Message::AppendEntries(AppendEntries {
            term,
            leader_id: leader,
            prev_log_index: prev.0,
            prev_log_term: prev.1,
            entries,
            leader_commit: commit,
            read_round: 0,
        }),
    )
}

fn vote(term: u64, candidate: NodeId, last_log_index: u64, last_log_term: u64) -> Input {
    message(
        candidate,
        Message::RequestVote(RequestVote {
            term,
            candidate_id: candidate,
            last_log_index,
            last_log_term,
        }),
    )
}

fn sent(to: NodeId, message: Message) -> Output {
    Output::Send {
        to,
        message: RaftMessage {
            message: Some(message),
        },
    }
}

fn vote_response(term: u64, vote_granted: bool) -> Message {
    Message::RequestVoteResponse(RequestVoteResponse { term, vote_granted })
}

fn append_response(term: u64, success: bool, match_index: u64) -> Message {
    Message::AppendEntriesResponse(AppendEntriesResponse {
        term,
        success,
        match_index,
        read_round: 0,
    })
}

fn apply(index: u64, data: &str) -> Output {
    Output::Apply {
        index,
        data: data.as_bytes().to_vec(),
    }
}

#[test]
fn stale_candidate_is_refused_and_votes_wait_for_a_silent_leader() {
    let mut node = open(1, SimDisk::default());
    node.step(0, append(1, 2, (0, 0), &[(1, "a"), (1, "b")], 0))
        .unwrap();
    assert!(node.step(1, vote(2, 2, 2, 1)).unwrap().is_empty());
    assert_eq!(node.term(), 1);
    assert_eq!(
        node.step(150, vote(2, 3, 1, 1)).unwrap(),
        vec![sent(3, vote_response(2, false))]
    );
    assert_eq!(
        node.step(151, vote(2, 2, 2, 1)).unwrap(),
        vec![sent(2, vote_response(2, true))]
    );
}

#[test]
fn conflicting_suffix_is_truncated_and_follower_catches_up() {
    let mut node = open(1, SimDisk::default());
    node.step(0, append(1, 2, (0, 0), &[(1, "a"), (1, "b"), (1, "c")], 0))
        .unwrap();
    assert_eq!(
        node.step(1, append(2, 3, (4, 2), &[(2, "y")], 0)).unwrap(),
        vec![sent(3, append_response(2, false, 3))]
    );
    assert_eq!(
        node.step(2, append(2, 3, (3, 2), &[(2, "y")], 0)).unwrap(),
        vec![sent(3, append_response(2, false, 2))]
    );
    assert_eq!(
        node.step(3, append(2, 3, (1, 1), &[(2, "x"), (2, "y")], 3))
            .unwrap(),
        vec![
            sent(3, append_response(2, true, 3)),
            apply(1, "a"),
            apply(2, "x"),
            apply(3, "y"),
        ]
    );
    assert_eq!(node.log_terms(), [1, 2, 2]);
    let reopened = open(1, node.into_disk());
    assert_eq!(reopened.log_terms(), [1, 2, 2]);
}

#[test]
fn hard_state_survives_reopen() {
    let mut node = open(1, SimDisk::default());
    node.step(0, Input::Tick).unwrap();
    let deadline = node.election_deadline;
    let outputs = node.step(deadline, Input::Tick).unwrap();
    assert_eq!(outputs.len(), 2);
    let mut disk = node.into_disk();
    disk.crash();
    let mut node = open(1, disk);
    assert_eq!((node.term(), node.voted_for), (1, Some(1)));
    assert_eq!(
        node.step(0, vote(1, 2, 0, 0)).unwrap(),
        vec![sent(2, vote_response(1, false))]
    );
}

#[test]
fn proposal_on_follower_returns_not_leader() {
    let mut node = open(1, SimDisk::default());
    assert_eq!(
        node.step(0, Input::Propose(vec![b"x".to_vec()])).unwrap(),
        vec![Output::NotLeader { leader: None }]
    );
    node.step(1, append(1, 2, (0, 0), &[], 0)).unwrap();
    assert_eq!(
        node.step(2, Input::Propose(vec![b"x".to_vec()])).unwrap(),
        vec![Output::NotLeader { leader: Some(2) }]
    );
}

#[test]
fn leader_commits_only_entries_from_its_own_term_by_majority() {
    let mut node = open(1, SimDisk::default());
    node.step(0, append(1, 2, (0, 0), &[(1, "old")], 0))
        .unwrap();
    node.step(0, Input::Tick).unwrap();
    let deadline = node.election_deadline;
    node.step(deadline, Input::Tick).unwrap();
    node.step(deadline, message(2, vote_response(2, true)))
        .unwrap();
    assert!(node.is_leader());
    assert_eq!(node.log_terms(), [1, 2]);
    assert!(
        node.step(deadline, message(2, append_response(2, true, 1)))
            .unwrap()
            .is_empty()
    );
    assert_eq!(node.commit_index(), 0);
    assert_eq!(
        node.step(deadline, message(3, append_response(2, true, 2)))
            .unwrap(),
        vec![apply(1, "old"), apply(2, "")]
    );
}

#[test]
fn append_entries_are_capped() {
    let mut node = Raft::open(
        1,
        voters(&[1, 2]),
        SimDisk::default(),
        RaftConfig {
            max_entries_per_append: 3,
            ..RaftConfig::default()
        },
    )
    .unwrap();
    node.step(0, Input::Tick).unwrap();
    let deadline = node.election_deadline;
    node.step(deadline, Input::Tick).unwrap();
    node.step(deadline, message(2, vote_response(1, true)))
        .unwrap();
    for i in 0..5 {
        node.step(deadline, Input::Propose(vec![vec![i]])).unwrap();
    }
    let outputs = node.step(deadline + 100, Input::Tick).unwrap();
    let Some(Output::Send {
        message: RaftMessage {
            message: Some(Message::AppendEntries(append)),
        },
        ..
    }) = outputs.first()
    else {
        panic!("expected AppendEntries, got {outputs:?}");
    };
    assert_eq!((append.prev_log_index, append.entries.len()), (0, 3));
}

#[test]
fn log_with_a_missing_middle_segment_fails_to_open() {
    let config = RaftConfig {
        log: LogConfig {
            segment_bytes: 64,
            ..LogConfig::default()
        },
        ..RaftConfig::default()
    };
    let mut node = Raft::open(1, voters(&[1, 2, 3]), SimDisk::default(), config).unwrap();
    let entries = [(1, "a"), (1, "b"), (1, "c"), (1, "d"), (1, "e")];
    node.step(0, append(1, 2, (0, 0), &entries, 0)).unwrap();
    let mut disk = node.into_disk();
    let segments: Vec<String> = disk
        .list()
        .unwrap()
        .into_iter()
        .filter(|name| name.ends_with(".log"))
        .collect();
    assert!(segments.len() >= 3, "{segments:?}");
    disk.remove(&segments[1]).unwrap();
    let err = Raft::open(1, voters(&[1, 2, 3]), disk, config)
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn node_id_zero_is_rejected() {
    let err = Raft::open(0, voters(&[1]), SimDisk::default(), RaftConfig::default())
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

fn elected_leader() -> Raft<SimDisk> {
    let mut node = open(1, SimDisk::default());
    node.step(0, Input::Tick).unwrap();
    let deadline = node.election_deadline;
    node.step(deadline, Input::Tick).unwrap();
    node.step(deadline, message(2, vote_response(1, true)))
        .unwrap();
    assert!(node.is_leader());
    node
}

#[test]
fn snapshot_is_written_and_reloaded() {
    let mut node = open(1, SimDisk::default());
    node.step(0, append(1, 2, (0, 0), &[(1, "a"), (1, "b"), (1, "c")], 3))
        .unwrap();
    node.step(
        1,
        Input::Snapshot {
            index: 2,
            data: b"state@2".to_vec(),
        },
    )
    .unwrap();
    assert_eq!((node.snapshot_index(), node.log_terms()), (2, &[1][..]));
    let mut disk = node.into_disk();
    disk.crash();
    let mut node = open(1, disk);
    assert_eq!(node.commit_index(), 2);
    assert_eq!(
        node.step(0, Input::Tick).unwrap(),
        vec![Output::Restore {
            index: 2,
            data: b"state@2".to_vec()
        }]
    );
    assert_eq!(
        node.step(1, append(1, 2, (3, 1), &[], 3)).unwrap(),
        vec![sent(2, append_response(1, true, 3)), apply(3, "c")]
    );
}

#[test]
fn follower_one_batch_behind_checkpoint_uses_retained_entries() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    leader
        .step(
            now,
            Input::Propose(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]),
        )
        .unwrap();
    leader
        .step(now, message(2, append_response(1, true, 4)))
        .unwrap();
    leader
        .step(now, message(3, append_response(1, true, 2)))
        .unwrap();
    leader
        .step(
            now,
            Input::Snapshot {
                index: 4,
                data: b"state@4".to_vec(),
            },
        )
        .unwrap();
    let output = leader
        .step(now, message(3, append_response(1, false, 2)))
        .unwrap();
    let [
        Output::Send {
            to: 3,
            message:
                RaftMessage {
                    message: Some(Message::AppendEntries(append)),
                },
        },
    ] = output.as_slice()
    else {
        panic!("expected retained entries");
    };
    assert_eq!((append.prev_log_index, append.prev_log_term), (2, 1));
    assert_eq!(
        append
            .entries
            .iter()
            .map(|e| e.data.as_slice())
            .collect::<Vec<_>>(),
        [b"b", b"c"]
    );
}

#[test]
fn lagging_follower_receives_install_snapshot() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    for value in ["a", "b", "c"] {
        leader
            .step(now, Input::Propose(vec![value.into()]))
            .unwrap();
    }
    leader
        .step(now, message(2, append_response(1, true, 4)))
        .unwrap();
    leader
        .step(
            now,
            Input::Snapshot {
                index: 4,
                data: b"state@4".to_vec(),
            },
        )
        .unwrap();
    let outputs = leader
        .step(now, message(3, append_response(1, false, 0)))
        .unwrap();
    let [
        Output::Send {
            to: 3,
            message:
                RaftMessage {
                    message: Some(Message::InstallSnapshot(install)),
                },
        },
    ] = &outputs[..]
    else {
        panic!("expected InstallSnapshot to node 3, got {outputs:?}");
    };
    assert_eq!((install.last_index, install.last_term), (4, 1));

    let mut follower = open(3, SimDisk::default());
    follower
        .step(now, append(1, 1, (0, 0), &[(1, "stale")], 0))
        .unwrap();
    let outputs = follower
        .step(now, message(1, Message::InstallSnapshot(install.clone())))
        .unwrap();
    assert_eq!(
        outputs,
        vec![
            Output::Restore {
                index: 4,
                data: b"state@4".to_vec()
            },
            sent(1, append_response(1, true, 4)),
        ]
    );
    assert_eq!(
        (follower.snapshot_index(), follower.log_terms()),
        (4, &[][..])
    );
    let reopened = open(3, follower.into_disk());
    assert_eq!((reopened.snapshot_index(), reopened.commit_index()), (4, 4));
}

fn membership(new: &[NodeId], old: &[NodeId]) -> Membership {
    Membership {
        voters: voters(new),
        old_voters: voters(old),
    }
}

fn config_entry(term: u64, config: &Membership) -> Entry {
    Entry {
        term,
        data: config.encode_to_vec(),
        config: true,
    }
}

fn ack(from: NodeId, match_index: u64) -> Input {
    message(from, append_response(1, true, match_index))
}

#[test]
fn joint_config_needs_both_majorities_to_commit() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    leader.step(now, ack(2, 1)).unwrap();
    assert_eq!(leader.commit_index(), 1);
    leader
        .step(now, Input::ChangeMembership(voters(&[1, 4, 5])))
        .unwrap();
    assert_eq!(leader.membership(), &membership(&[1, 4, 5], &[1, 2, 3]));
    leader.step(now, ack(4, 2)).unwrap();
    leader.step(now, ack(5, 2)).unwrap();
    assert_eq!(leader.commit_index(), 1);
    leader.step(now, ack(2, 2)).unwrap();
    assert_eq!(leader.commit_index(), 2);
    assert_eq!(leader.membership(), &membership(&[1, 4, 5], &[]));
}

#[test]
fn joint_config_needs_both_majorities_to_elect() {
    let mut node = open(1, SimDisk::default());
    let joint = config_entry(1, &membership(&[1, 4, 5], &[1, 2, 3]));
    let append_joint = message(
        2,
        Message::AppendEntries(AppendEntries {
            term: 1,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![joint],
            leader_commit: 0,
            read_round: 0,
        }),
    );
    node.step(0, append_joint).unwrap();
    let deadline = node.election_deadline;
    let outputs = node.step(deadline, Input::Tick).unwrap();
    let targets: Vec<NodeId> = outputs
        .iter()
        .map(|output| match output {
            Output::Send { to, .. } => *to,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(targets, [2, 3, 4, 5]);
    node.step(deadline, message(4, vote_response(2, true)))
        .unwrap();
    node.step(deadline, message(5, vote_response(2, true)))
        .unwrap();
    assert!(!node.is_leader());
    node.step(deadline, message(2, vote_response(2, true)))
        .unwrap();
    assert!(node.is_leader());
}

#[test]
fn removed_leader_steps_down_once_the_new_config_commits() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    leader.step(now, ack(2, 1)).unwrap();
    leader
        .step(now, Input::ChangeMembership(voters(&[2, 3, 4])))
        .unwrap();
    leader.step(now, ack(2, 2)).unwrap();
    leader.step(now, ack(3, 2)).unwrap();
    assert_eq!(leader.membership(), &membership(&[2, 3, 4], &[]));
    assert!(leader.is_leader());
    leader.step(now, ack(2, 3)).unwrap();
    assert!(leader.is_leader());
    leader.step(now, ack(4, 3)).unwrap();
    assert_eq!(leader.commit_index(), 3);
    assert!(!leader.is_leader());
    assert!(leader.step(now + 10_000, Input::Tick).unwrap().is_empty());
}

#[test]
fn second_membership_change_is_refused_while_one_is_pending() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    leader.step(now, ack(2, 1)).unwrap();
    leader
        .step(now, Input::ChangeMembership(voters(&[1, 2, 3, 4])))
        .unwrap();
    assert_eq!(
        leader
            .step(now, Input::ChangeMembership(voters(&[1, 2])))
            .unwrap(),
        vec![Output::ChangeRefused]
    );
    let mut follower = open(2, SimDisk::default());
    assert_eq!(
        follower
            .step(0, Input::ChangeMembership(voters(&[1, 2])))
            .unwrap(),
        vec![Output::NotLeader { leader: None }]
    );
}

#[test]
fn node_without_a_config_never_campaigns() {
    let mut node = Raft::open(4, Vec::new(), SimDisk::default(), RaftConfig::default()).unwrap();
    assert!(node.step(0, Input::Tick).unwrap().is_empty());
    assert!(node.step(10_000, Input::Tick).unwrap().is_empty());
    assert_eq!(node.term(), 0);
}

fn read_ack(from: NodeId, match_index: u64, read_round: u64) -> Input {
    message(
        from,
        Message::AppendEntriesResponse(AppendEntriesResponse {
            term: 1,
            success: true,
            match_index,
            read_round,
        }),
    )
}

#[test]
fn read_index_waits_for_a_heartbeat_round_and_refuses_on_a_follower() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    assert!(leader.step(now, Input::Read(7)).unwrap().is_empty());
    let outputs = leader.step(now, ack(2, 1)).unwrap();
    assert_eq!(leader.commit_index(), 1);
    assert!(
        outputs
            .iter()
            .all(|output| matches!(output, Output::Send { .. } | Output::Apply { .. }))
    );
    assert!(outputs.iter().any(|output| matches!(
        output,
        Output::Send {
            message: RaftMessage {
                message: Some(Message::AppendEntries(AppendEntries { read_round: 1, .. }))
            },
            ..
        }
    )));
    assert!(leader.step(now, read_ack(3, 1, 0)).unwrap().is_empty());
    assert_eq!(
        leader.step(now, read_ack(3, 1, 1)).unwrap(),
        vec![Output::ReadReady { id: 7, index: 1 }]
    );
    let mut follower = open(2, SimDisk::default());
    assert_eq!(
        follower.step(0, Input::Read(8)).unwrap(),
        vec![Output::NotLeader { leader: None }]
    );
}

fn appends(outputs: &[Output]) -> Vec<(NodeId, usize)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Send {
                to,
                message:
                    RaftMessage {
                        message: Some(Message::AppendEntries(append)),
                    },
            } => Some((*to, append.entries.len())),
            _ => None,
        })
        .collect()
}

#[test]
fn leader_writes_a_ready_batch_with_one_sync_and_commits_it_only_on_a_majority() {
    let mut leader = elected_leader();
    let now = leader.election_deadline;
    let before = leader.disk_mut().syncs();
    let batch = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
    let outputs = leader.step(now, Input::Propose(batch)).unwrap();
    assert_eq!(leader.disk_mut().syncs() - before, 1);
    assert_eq!(appends(&outputs), [(2, 4), (3, 4)]);
    assert_eq!(outputs.len(), 2);
    assert_eq!(leader.commit_index(), 0);
    let outputs = leader.step(now, ack(2, 4)).unwrap();
    assert_eq!(
        outputs,
        [apply(1, ""), apply(2, "a"), apply(3, "b"), apply(4, "c")]
    );
    let mut disk = leader.into_disk();
    disk.crash();
    assert_eq!(open(1, disk).log_terms(), [1, 1, 1, 1]);
}

#[test]
fn follower_syncs_once_per_append_entries_before_acknowledging() {
    let mut follower = open(2, SimDisk::default());
    follower.step(0, append(1, 1, (0, 0), &[], 0)).unwrap();
    let before = follower.disk_mut().syncs();
    let entries = [(1, "a"), (1, "b"), (1, "c")];
    let outputs = follower.step(1, append(1, 1, (0, 0), &entries, 0)).unwrap();
    assert_eq!(follower.disk_mut().syncs() - before, 1);
    assert_eq!(outputs, [sent(1, append_response(1, true, 3))]);
    let mut disk = follower.into_disk();
    disk.crash();
    assert_eq!(open(2, disk).log_terms(), [1, 1, 1]);
}

#[test]
fn append_entries_at_index_zero_with_a_nonzero_term_is_refused() {
    let mut node = open(2, SimDisk::default());
    assert_eq!(
        node.step(0, append(1, 1, (0, 1), &[], 0)).unwrap(),
        vec![sent(1, append_response(1, false, 0))]
    );
}

#[test]
fn restarted_node_campaigns_when_its_latest_config_makes_it_a_voter() {
    let mut node = Raft::open(4, Vec::new(), SimDisk::default(), RaftConfig::default()).unwrap();
    let configs = [
        config_entry(1, &membership(&[1, 2, 3], &[])),
        config_entry(1, &membership(&[1, 2, 4], &[1, 2, 3])),
        config_entry(1, &membership(&[1, 2, 4], &[])),
    ];
    let append_configs = message(
        1,
        Message::AppendEntries(AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: configs.to_vec(),
            leader_commit: 3,
            read_round: 0,
        }),
    );
    node.step(0, append_configs).unwrap();
    node.step(
        1,
        Input::Snapshot {
            index: 1,
            data: Vec::new(),
        },
    )
    .unwrap();
    let mut node = Raft::open(4, Vec::new(), node.into_disk(), RaftConfig::default()).unwrap();
    assert_eq!(node.committed_membership().1, &membership(&[1, 2, 3], &[]));
    node.step(0, Input::Tick).unwrap();
    let outputs = node.step(10_000, Input::Tick).unwrap();
    assert!(
        outputs.iter().any(|o| matches!(
            o,
            Output::Send {
                message: RaftMessage {
                    message: Some(Message::RequestVote(_))
                },
                ..
            }
        )),
        "{outputs:?}"
    );
}

fn checkpoint(leader: &mut Raft<SimDisk>, now: u64, entries: usize) -> u64 {
    for _ in 0..entries {
        leader
            .step(now, Input::Propose(vec![b"x".to_vec()]))
            .unwrap();
    }
    let last = leader.last_index();
    leader
        .step(now, message(2, append_response(1, true, last)))
        .unwrap();
    leader
        .step(
            now,
            Input::Snapshot {
                index: last,
                data: Vec::new(),
            },
        )
        .unwrap();
    last
}

fn pinned_leader(max_pinned_entries: u64) -> (Raft<SimDisk>, u64) {
    let config = RaftConfig {
        catch_up_entries: 0,
        max_pinned_entries,
        log: LogConfig {
            segment_bytes: 64,
            ..LogConfig::default()
        },
        ..RaftConfig::default()
    };
    let mut leader = Raft::open(1, voters(&[1, 2, 3]), SimDisk::default(), config).unwrap();
    leader.step(0, Input::Tick).unwrap();
    let now = leader.election_deadline;
    leader.step(now, Input::Tick).unwrap();
    leader
        .step(now, message(2, vote_response(1, true)))
        .unwrap();
    assert_eq!(checkpoint(&mut leader, now, 3), 4);
    leader
        .step(now, message(3, append_response(1, false, 0)))
        .unwrap();
    assert_eq!(leader.pins, BTreeMap::from([(3, 4)]));
    assert_eq!(checkpoint(&mut leader, now, 4), 8);
    (leader, now)
}

fn sent_to_3(outputs: &[Output]) -> &Message {
    outputs
        .iter()
        .find_map(|output| match output {
            Output::Send {
                to: 3,
                message: RaftMessage { message: Some(m) },
            } => Some(m),
            _ => None,
        })
        .expect("a message to node 3")
}

#[test]
fn pinned_follower_continues_from_the_log_until_it_catches_up() {
    let (mut leader, now) = pinned_leader(1_000_000);
    leader
        .step(now, message(3, append_response(1, true, 4)))
        .unwrap();
    let outputs = leader.step(now + 100, Input::Tick).unwrap();
    let Message::AppendEntries(append) = sent_to_3(&outputs) else {
        panic!("expected entries after the pinned snapshot, got {outputs:?}");
    };
    assert_eq!(
        (
            append.prev_log_index,
            append.prev_log_term,
            append.entries.len()
        ),
        (4, 1, 4)
    );
    leader
        .step(now + 100, message(3, append_response(1, true, 8)))
        .unwrap();
    assert!(leader.pins.is_empty());
}

#[test]
fn pin_outlasts_the_install_and_is_dropped_once_the_follower_is_silent_after_it() {
    let (mut leader, now) = pinned_leader(1_000_000);
    let silence = 10 * leader.config.election_max_ms + 1;
    assert_eq!(checkpoint(&mut leader, now + silence, 4), 12);
    assert_eq!(leader.pins, BTreeMap::from([(3, 4)]));
    let installed = now + silence;
    leader
        .step(installed, message(3, append_response(1, true, 4)))
        .unwrap();
    assert_eq!(checkpoint(&mut leader, installed + silence, 4), 16);
    assert!(leader.pins.is_empty());
    let outputs = leader.step(installed + silence, Input::Tick).unwrap();
    let Message::InstallSnapshot(install) = sent_to_3(&outputs) else {
        panic!("expected a new snapshot, got {outputs:?}");
    };
    assert_eq!(install.last_index, 16);
}

#[test]
fn leader_re_elected_with_the_same_id_keeps_its_pins() {
    let (mut leader, now) = pinned_leader(1_000_000);
    for _ in 0..4 {
        leader
            .step(now, Input::Propose(vec![b"x".to_vec()]))
            .unwrap();
    }
    leader
        .step(now, message(2, append_response(1, true, 12)))
        .unwrap();
    leader
        .step(now, message(2, append_response(2, false, 0)))
        .unwrap();
    assert!(!leader.is_leader());
    leader
        .step(
            now,
            Input::Snapshot {
                index: 12,
                data: Vec::new(),
            },
        )
        .unwrap();
    let deadline = leader.election_deadline;
    leader.step(deadline, Input::Tick).unwrap();
    leader
        .step(deadline, message(2, vote_response(3, true)))
        .unwrap();
    assert!(leader.is_leader());
    assert_eq!(leader.pins, BTreeMap::from([(3, 4)]));
    leader
        .step(deadline, append(4, 2, (12, 1), &[], 12))
        .unwrap();
    assert!(leader.pins.is_empty());
}

#[test]
fn pin_is_dropped_past_the_cap() {
    let (mut leader, now) = pinned_leader(3);
    assert!(leader.pins.is_empty());
    let outputs = leader.step(now + 100, Input::Tick).unwrap();
    let Message::InstallSnapshot(install) = sent_to_3(&outputs) else {
        panic!("expected a new snapshot, got {outputs:?}");
    };
    assert_eq!(install.last_index, 8);
}
