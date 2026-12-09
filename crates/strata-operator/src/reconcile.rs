#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub node_id: u64,
    pub leader: bool,
    pub term: u64,
    pub commit: u64,
    pub applied: u64,
    pub voters: Vec<(u64, String)>,
    pub joint: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodState {
    pub ordinal: usize,
    pub name: String,
    pub peer_addr: String,
    pub image: String,
    pub ready: bool,
    pub terminating: bool,
    pub status: Option<NodeStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterState {
    pub desired_replicas: usize,
    pub desired_image: String,
    pub sts_replicas: usize,
    pub pods: Vec<PodState>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    None,
    Wait,
    ScaleStatefulSet(usize),
    ChangeMembership {
        leader_pod: String,
        voters: Vec<(u64, String)>,
    },
    DeletePod(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub phase: String,
    pub ready_replicas: i32,
    pub current_leader: Option<u64>,
    pub action: Action,
}

pub fn decide(state: &ClusterState) -> Plan {
    let desired = state.desired_replicas.max(3);
    let ready_replicas = state
        .pods
        .iter()
        .filter(|p| p.ready && !p.terminating)
        .count() as i32;

    let leader_pod = state
        .pods
        .iter()
        .filter(|p| !p.terminating)
        .filter_map(|p| p.status.as_ref().filter(|s| s.leader).map(|s| (p, s)))
        .max_by_key(|(_, s)| s.term);

    let Some((leader_pod, leader)) = leader_pod else {
        if state.sts_replicas < 3 {
            return Plan {
                phase: "Bootstrapping".to_string(),
                ready_replicas,
                current_leader: None,
                action: Action::ScaleStatefulSet(3),
            };
        }
        return Plan {
            phase: if ready_replicas < state.sts_replicas as i32 {
                "Bootstrapping".to_string()
            } else {
                "Degraded".to_string()
            },
            ready_replicas,
            current_leader: None,
            action: Action::Wait,
        };
    };

    let current_leader = Some(leader.node_id);
    if leader.joint || state.pods.iter().any(|p| p.terminating) {
        return Plan {
            phase: "Reconciling".to_string(),
            ready_replicas,
            current_leader,
            action: Action::Wait,
        };
    }

    for pod in state
        .pods
        .iter()
        .filter(|p| p.ordinal < state.sts_replicas && p.ready)
    {
        let Some(status) = &pod.status else {
            continue;
        };
        if let Some((old_id, _)) = leader
            .voters
            .iter()
            .find(|(id, addr)| *addr == pod.peer_addr && *id != status.node_id)
        {
            let voters = leader
                .voters
                .iter()
                .map(|(id, addr)| {
                    if *id == *old_id {
                        (status.node_id, pod.peer_addr.clone())
                    } else {
                        (*id, addr.clone())
                    }
                })
                .collect();
            return Plan {
                phase: "Replacing".to_string(),
                ready_replicas,
                current_leader,
                action: Action::ChangeMembership {
                    leader_pod: leader_pod.name.clone(),
                    voters,
                },
            };
        }
    }

    let voters_caught_up = leader.voters.iter().all(|(id, _)| {
        state.pods.iter().any(|p| {
            p.ready
                && p.status
                    .as_ref()
                    .is_some_and(|s| s.node_id == *id && s.applied >= leader.commit)
        })
    });
    if !voters_caught_up {
        let phase = if state
            .pods
            .iter()
            .any(|p| p.ordinal < desired && p.image != state.desired_image)
        {
            "Upgrading"
        } else if state.sts_replicas != desired {
            "Scaling"
        } else {
            "Reconciling"
        };
        return Plan {
            phase: phase.to_string(),
            ready_replicas,
            current_leader,
            action: Action::Wait,
        };
    }

    for ordinal in 0..state.sts_replicas.min(desired) {
        let Some(pod) = state.pods.iter().find(|p| p.ordinal == ordinal) else {
            return Plan {
                phase: "ScalingUp".to_string(),
                ready_replicas,
                current_leader,
                action: Action::Wait,
            };
        };
        let Some(status) = pod.ready.then_some(pod.status.as_ref()).flatten() else {
            return Plan {
                phase: "ScalingUp".to_string(),
                ready_replicas,
                current_leader,
                action: Action::Wait,
            };
        };
        if !leader.voters.iter().any(|(id, _)| *id == status.node_id) {
            let mut voters = leader.voters.clone();
            voters.push((status.node_id, pod.peer_addr.clone()));
            return Plan {
                phase: "ScalingUp".to_string(),
                ready_replicas,
                current_leader,
                action: Action::ChangeMembership {
                    leader_pod: leader_pod.name.clone(),
                    voters,
                },
            };
        }
    }

    if state.sts_replicas < desired {
        return Plan {
            phase: "ScalingUp".to_string(),
            ready_replicas,
            current_leader,
            action: Action::ScaleStatefulSet(state.sts_replicas + 1),
        };
    }

    if state.sts_replicas > desired {
        let top = state.sts_replicas - 1;
        let top_pod = state.pods.iter().find(|p| p.ordinal == top);
        let in_voters = top_pod.is_some_and(|pod| {
            leader.voters.iter().any(|(id, addr)| {
                *addr == pod.peer_addr || pod.status.as_ref().is_some_and(|s| s.node_id == *id)
            })
        });
        if in_voters {
            if leader.voters.len() <= 3 {
                return Plan {
                    phase: "Ready".to_string(),
                    ready_replicas,
                    current_leader,
                    action: Action::None,
                };
            }
            let pod = top_pod.expect("checked above");
            let voters = leader
                .voters
                .iter()
                .filter(|(id, addr)| {
                    *addr != pod.peer_addr && pod.status.as_ref().is_none_or(|s| s.node_id != *id)
                })
                .cloned()
                .collect();
            return Plan {
                phase: "ScalingDown".to_string(),
                ready_replicas,
                current_leader,
                action: Action::ChangeMembership {
                    leader_pod: leader_pod.name.clone(),
                    voters,
                },
            };
        }
        return Plan {
            phase: "ScalingDown".to_string(),
            ready_replicas,
            current_leader,
            action: Action::ScaleStatefulSet(state.sts_replicas - 1),
        };
    }

    let mut outdated: Vec<&PodState> = state
        .pods
        .iter()
        .filter(|p| p.ordinal < desired && p.image != state.desired_image)
        .collect();
    if !outdated.is_empty() {
        outdated.sort_by_key(|p| {
            let is_leader = p
                .status
                .as_ref()
                .is_some_and(|s| s.node_id == leader.node_id);
            (is_leader, std::cmp::Reverse(p.ordinal))
        });
        return Plan {
            phase: "Upgrading".to_string(),
            ready_replicas,
            current_leader,
            action: Action::DeletePod(outdated[0].name.clone()),
        };
    }

    if ready_replicas == desired as i32 && leader.voters.len() == desired {
        Plan {
            phase: "Ready".to_string(),
            ready_replicas,
            current_leader,
            action: Action::None,
        }
    } else {
        Plan {
            phase: "Reconciling".to_string(),
            ready_replicas,
            current_leader,
            action: Action::Wait,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn voters(n: usize) -> Vec<(u64, String)> {
        (0..n)
            .map(|i| (i as u64 + 1, format!("demo-{i}.demo-peers:7111")))
            .collect()
    }

    fn pod(
        ordinal: usize,
        node_id: u64,
        leader: bool,
        image: &str,
        applied: u64,
        v: &[(u64, String)],
    ) -> PodState {
        PodState {
            ordinal,
            name: format!("demo-{ordinal}"),
            peer_addr: format!("demo-{ordinal}.demo-peers:7111"),
            image: image.to_string(),
            ready: true,
            terminating: false,
            status: Some(NodeStatus {
                node_id,
                leader,
                term: 2,
                commit: 100,
                applied,
                voters: v.to_vec(),
                joint: false,
            }),
        }
    }

    #[test]
    fn rolling_upgrade_restarts_followers_first_and_leader_last() {
        let v = voters(3);
        let mut state = ClusterState {
            desired_replicas: 3,
            desired_image: "strata:v2".to_string(),
            sts_replicas: 3,
            pods: vec![
                pod(0, 1, false, "strata:v1", 100, &v),
                pod(1, 2, false, "strata:v1", 100, &v),
                pod(2, 3, true, "strata:v1", 100, &v),
            ],
        };
        let plan = decide(&state);
        assert_eq!(plan.phase, "Upgrading");
        assert_eq!(plan.action, Action::DeletePod("demo-1".to_string()));

        state.pods[1].image = "strata:v2".to_string();
        state.pods[1].status.as_mut().unwrap().applied = 90;
        assert_eq!(decide(&state).action, Action::Wait);

        state.pods[1].status.as_mut().unwrap().applied = 100;
        assert_eq!(
            decide(&state).action,
            Action::DeletePod("demo-0".to_string())
        );

        state.pods[0].image = "strata:v2".to_string();
        assert_eq!(
            decide(&state).action,
            Action::DeletePod("demo-2".to_string())
        );

        state.pods[2].image = "strata:v2".to_string();
        let done = decide(&state);
        assert_eq!(done.phase, "Ready");
        assert_eq!(done.action, Action::None);
    }

    #[test]
    fn scale_up_adds_pod_before_membership_change() {
        let v3 = voters(3);
        let mut state = ClusterState {
            desired_replicas: 5,
            desired_image: "strata:v1".to_string(),
            sts_replicas: 3,
            pods: vec![
                pod(0, 1, true, "strata:v1", 100, &v3),
                pod(1, 2, false, "strata:v1", 100, &v3),
                pod(2, 3, false, "strata:v1", 100, &v3),
            ],
        };
        assert_eq!(decide(&state).action, Action::ScaleStatefulSet(4));

        state.sts_replicas = 4;
        assert_eq!(decide(&state).action, Action::Wait);

        state.pods.push(pod(3, 4, false, "strata:v1", 0, &[]));
        assert_eq!(
            decide(&state).action,
            Action::ChangeMembership {
                leader_pod: "demo-0".to_string(),
                voters: voters(4),
            }
        );

        let v4 = voters(4);
        for p in &mut state.pods {
            p.status.as_mut().unwrap().voters = v4.clone();
        }
        assert_eq!(decide(&state).action, Action::Wait);

        state.pods[3].status.as_mut().unwrap().applied = 100;
        assert_eq!(decide(&state).action, Action::ScaleStatefulSet(5));
    }

    #[test]
    fn scale_down_removes_membership_before_deleting_pod_and_stops_at_three() {
        let v4 = voters(4);
        let mut state = ClusterState {
            desired_replicas: 2,
            desired_image: "strata:v1".to_string(),
            sts_replicas: 4,
            pods: vec![
                pod(0, 1, true, "strata:v1", 100, &v4),
                pod(1, 2, false, "strata:v1", 100, &v4),
                pod(2, 3, false, "strata:v1", 100, &v4),
                pod(3, 4, false, "strata:v1", 100, &v4),
            ],
        };
        assert_eq!(
            decide(&state).action,
            Action::ChangeMembership {
                leader_pod: "demo-0".to_string(),
                voters: voters(3),
            }
        );

        let v3 = voters(3);
        for p in &mut state.pods {
            p.status.as_mut().unwrap().voters = v3.clone();
        }
        assert_eq!(decide(&state).action, Action::ScaleStatefulSet(3));

        state.sts_replicas = 3;
        state.pods.pop();
        let done = decide(&state);
        assert_eq!(done.phase, "Ready");
        assert_eq!(done.action, Action::None);
    }

    #[test]
    fn lost_volume_pod_is_replaced_via_membership_change() {
        let v3 = voters(3);
        let state = ClusterState {
            desired_replicas: 3,
            desired_image: "strata:v1".to_string(),
            sts_replicas: 3,
            pods: vec![
                pod(0, 1, true, "strata:v1", 100, &v3),
                pod(1, 2, false, "strata:v1", 100, &v3),
                pod(2, 103, false, "strata:v1", 0, &[]),
            ],
        };
        let plan = decide(&state);
        assert_eq!(plan.phase, "Replacing");
        assert_eq!(
            plan.action,
            Action::ChangeMembership {
                leader_pod: "demo-0".to_string(),
                voters: vec![
                    (1, "demo-0.demo-peers:7111".to_string()),
                    (2, "demo-1.demo-peers:7111".to_string()),
                    (103, "demo-2.demo-peers:7111".to_string()),
                ],
            }
        );
    }
}
