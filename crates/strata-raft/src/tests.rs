use strata_sim::SimDisk;

use super::*;

fn open(id: NodeId, disk: SimDisk) -> Raft<SimDisk> {
    let peers = [1, 2, 3].into_iter().filter(|&peer| peer != id).collect();
    Raft::open(id, peers, disk, RaftConfig::default()).unwrap()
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
    })
}

fn apply(index: u64, data: &str) -> Output {
    Output::Apply {
        index,
        data: data.as_bytes().to_vec(),
    }
}

#[test]
fn candidate_with_stale_log_is_refused() {
    let mut node = open(1, SimDisk::default());
    node.step(0, append(1, 2, (0, 0), &[(1, "a"), (1, "b")], 0))
        .unwrap();
    assert_eq!(
        node.step(1, vote(2, 3, 1, 1)).unwrap(),
        vec![sent(3, vote_response(2, false))]
    );
    assert_eq!(
        node.step(2, vote(2, 2, 2, 1)).unwrap(),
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
        node.step(0, Input::Propose(b"x".to_vec())).unwrap(),
        vec![Output::NotLeader { leader: None }]
    );
    node.step(1, append(1, 2, (0, 0), &[], 0)).unwrap();
    assert_eq!(
        node.step(2, Input::Propose(b"x".to_vec())).unwrap(),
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
        vec![2],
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
        node.step(deadline, Input::Propose(vec![i])).unwrap();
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
fn node_id_zero_is_rejected() {
    let err = Raft::open(0, vec![1], SimDisk::default(), RaftConfig::default())
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}
