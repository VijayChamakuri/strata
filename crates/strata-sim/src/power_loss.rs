use std::collections::BTreeMap;

use prost::Message;
use strata_broker::{BrokerConfig, Machine};
use strata_core::{Disk, Network, NodeId, SplitMix64};
use strata_proto::v1::command::Op;
use strata_proto::v1::raft_message::Message as RaftMessageKind;
use strata_proto::v1::{Command, Member, Put, RaftMessage};
use strata_raft::{Input, Output, Raft, RaftConfig};

use crate::{DiskFaults, SimClock, SimDisk, SimEndpoint, SimNetwork};

const NODES: [NodeId; 3] = [1, 2, 3];
const CLIENTS: usize = 3;
const ACTIVE_MS: u64 = 3000;
const SETTLE_MS: u64 = 2000;
const MAX_DELAY_MS: u64 = 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PowerLossReport {
    pub seed: u64,
    pub power_losses: u64,
    pub full_cluster_power_losses: u64,
    pub acknowledged_writes: u64,
    pub acknowledged_writes_lost: u64,
    pub recovery_errors: u64,
    pub violation: Option<String>,
}

struct Node {
    id: NodeId,
    endpoint: SimEndpoint,
    raft: Option<Raft<SimDisk>>,
    parked: Option<SimDisk>,
    restart_at: u64,
    crash_by: Option<u64>,
    machine: Machine<SimDisk>,
    applied: u64,
}

struct Pending {
    op_id: u64,
    key: Vec<u8>,
    value: Vec<u8>,
    accepted_by: Option<usize>,
    deadline: u64,
}

struct Client {
    id: u64,
    op_id: u64,
    leader: usize,
    next_at: u64,
    pending: Option<Pending>,
}

fn voters() -> Vec<Member> {
    NODES
        .iter()
        .map(|&id| Member {
            id,
            addr: String::new(),
        })
        .collect()
}

fn machine(disk: &SimDisk) -> Machine<SimDisk> {
    Machine::new(
        disk.scoped("topics").expect("SimDisk scopes never fail"),
        BrokerConfig::default(),
    )
}

pub fn run_power_loss(seed: u64) -> PowerLossReport {
    run_power_loss_with_faults(
        seed,
        DiskFaults {
            torn_writes: true,
            fsync_lie_per_mille: 0,
        },
    )
}

pub fn run_power_loss_with_faults(seed: u64, faults: DiskFaults) -> PowerLossReport {
    let mut master = SplitMix64::new(seed);
    let clock = SimClock::default();
    let network = SimNetwork::new(master.next_u64(), clock.clone(), MAX_DELAY_MS);
    let raft_config = RaftConfig {
        seed: master.next_u64(),
        snapshot_every: 20 + master.next_u64() % 40,
        ..RaftConfig::default()
    };
    let mut rng = SplitMix64::new(master.next_u64());
    let mut nodes: Vec<Node> = NODES
        .iter()
        .map(|&id| {
            let disk = SimDisk::with_faults(master.next_u64(), faults);
            Node {
                id,
                endpoint: network.endpoint(id),
                machine: machine(&disk),
                raft: Some(Raft::open(id, voters(), disk, raft_config).expect("empty SimDisk")),
                parked: None,
                restart_at: 0,
                crash_by: None,
                applied: 0,
            }
        })
        .collect();
    let mut clients: Vec<Client> = (1..=CLIENTS as u64)
        .map(|id| Client {
            id,
            op_id: 0,
            leader: rng.below(NODES.len() as u64) as usize,
            next_at: rng.below(50),
            pending: None,
        })
        .collect();

    let mut acked: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut power_losses = 0u64;
    let mut full_cluster_power_losses = 0u64;
    let mut recovery_errors = 0u64;
    let mut violation: Option<String> = None;
    let full_cut_at = 1200 + rng.below(1000);
    let mut next_cut_at = 300 + rng.below(300);

    let crash_node = |node: &mut Node,
                      network: &SimNetwork,
                      rng: &mut SplitMix64,
                      now: u64,
                      power_losses: &mut u64| {
        if let Some(raft) = node.raft.take() {
            let mut disk = raft.into_disk();
            disk.crash();
            node.parked = Some(disk);
            node.restart_at = now + 80 + rng.below(350);
            node.crash_by = None;
            network.set_down(node.id, true);
            *power_losses += 1;
        }
    };

    let total_ms = ACTIVE_MS + SETTLE_MS;
    'sim: for now in 0..total_ms {
        if now == ACTIVE_MS {
            for node in &mut nodes {
                if node.crash_by.is_some() {
                    crash_node(node, &network, &mut rng, now, &mut power_losses);
                }
                node.restart_at = node.restart_at.min(now);
                if let Some(raft) = node.raft.as_mut() {
                    raft.disk_mut().set_faults(DiskFaults::default());
                }
                if let Some(disk) = node.parked.as_mut() {
                    disk.set_faults(DiskFaults::default());
                }
            }
        } else if now < ACTIVE_MS {
            if full_cluster_power_losses == 0 && now >= full_cut_at && !acked.is_empty() {
                for node in &mut nodes {
                    crash_node(node, &network, &mut rng, now, &mut power_losses);
                    node.restart_at = now + 100 + rng.below(200);
                }
                full_cluster_power_losses += 1;
                next_cut_at = now + 500 + rng.below(300);
            } else if now >= next_cut_at
                && nodes
                    .iter()
                    .all(|n| n.raft.is_some() && n.crash_by.is_none())
            {
                let leader = nodes
                    .iter()
                    .position(|n| n.raft.as_ref().is_some_and(Raft::is_leader));
                let target = match leader {
                    Some(l) if rng.below(2) == 0 => l,
                    _ => rng.below(nodes.len() as u64) as usize,
                };
                let ops = rng.below(3);
                nodes[target].crash_by = Some(now + 150);
                nodes[target]
                    .raft
                    .as_mut()
                    .expect("all up")
                    .disk_mut()
                    .fail_after(ops);
                next_cut_at = now + 400 + rng.below(400);
            }
            for node in &mut nodes {
                if node.crash_by.is_some_and(|by| now >= by) {
                    crash_node(node, &network, &mut rng, now, &mut power_losses);
                }
            }
        }

        for node in &mut nodes {
            if node.restart_at > now {
                continue;
            }
            let Some(disk) = node.parked.take() else {
                continue;
            };
            node.machine = machine(&disk);
            match Raft::open(node.id, voters(), disk, raft_config) {
                Ok(raft) => {
                    node.raft = Some(raft);
                    node.applied = 0;
                    network.set_down(node.id, false);
                }
                Err(err) => {
                    recovery_errors += 1;
                    violation = Some(format!(
                        "seed {seed}: recovery error on node {} at {now} ms: {err}",
                        node.id
                    ));
                    break 'sim;
                }
            }
        }

        for (i, node) in nodes.iter_mut().enumerate() {
            while let Some(env) = node.endpoint.recv() {
                let message = RaftMessage::decode(env.payload.as_slice()).expect("valid message");
                let input = Input::Message {
                    from: env.from,
                    message,
                };
                if let Err(err) = step_node(
                    node,
                    &mut clients,
                    &mut acked,
                    &network,
                    &mut rng,
                    now,
                    i,
                    input,
                    raft_config.snapshot_every,
                    &mut power_losses,
                ) {
                    violation = Some(format!("seed {seed}: {err} at {now} ms"));
                    break 'sim;
                }
            }
        }

        for c in 0..clients.len() {
            if clients[c].pending.is_none() {
                if now < clients[c].next_at || now >= ACTIVE_MS {
                    continue;
                }
                clients[c].op_id += 1;
                let id = clients[c].id;
                let op_id = clients[c].op_id;
                clients[c].pending = Some(Pending {
                    op_id,
                    key: format!("k-{id}-{op_id}").into_bytes(),
                    value: format!("v-{seed}-{id}-{op_id}").into_bytes(),
                    accepted_by: None,
                    deadline: now + 500,
                });
            }
            if clients[c]
                .pending
                .as_ref()
                .is_some_and(|p| now >= p.deadline)
            {
                clients[c].leader = (clients[c].leader + 1) % nodes.len();
                clients[c].pending = None;
                clients[c].next_at = now + rng.below(20);
                continue;
            }
            if clients[c]
                .pending
                .as_ref()
                .is_some_and(|p| p.accepted_by.is_some())
            {
                continue;
            }
            let target = clients[c].leader;
            if nodes[target].raft.is_none() {
                clients[c].leader = (target + 1) % nodes.len();
                continue;
            }
            let id = clients[c].id;
            let (op_id, key, value) = {
                let pending = clients[c].pending.as_mut().expect("pending");
                pending.accepted_by = Some(target);
                (pending.op_id, pending.key.clone(), pending.value.clone())
            };
            let command = Command {
                client_id: id,
                op_id,
                op: Some(Op::Put(Put { key, value })),
                now_ms: now,
            };
            match step_node(
                &mut nodes[target],
                &mut clients,
                &mut acked,
                &network,
                &mut rng,
                now,
                target,
                Input::Propose(vec![command.encode_to_vec()]),
                raft_config.snapshot_every,
                &mut power_losses,
            ) {
                Ok(Some(hint)) => {
                    if let Some(p) = clients[c].pending.as_mut() {
                        p.accepted_by = None;
                    }
                    clients[c].leader =
                        hint.map_or((target + 1) % nodes.len(), |id| id as usize - 1);
                }
                Ok(None) => {}
                Err(err) => {
                    violation = Some(format!("seed {seed}: {err} at {now} ms"));
                    break 'sim;
                }
            }
        }

        for (i, node) in nodes.iter_mut().enumerate() {
            if let Err(err) = step_node(
                node,
                &mut clients,
                &mut acked,
                &network,
                &mut rng,
                now,
                i,
                Input::Tick,
                raft_config.snapshot_every,
                &mut power_losses,
            ) {
                violation = Some(format!("seed {seed}: {err} at {now} ms"));
                break 'sim;
            }
        }
        clock.advance(1);
    }

    let mut acknowledged_writes_lost = 0u64;
    if violation.is_none() {
        let leader = nodes
            .iter()
            .filter_map(|n| {
                n.raft
                    .as_ref()
                    .filter(|r| r.is_leader())
                    .map(|r| (r.term(), n))
            })
            .max_by_key(|(term, _)| *term)
            .map(|(_, n)| n);
        match leader {
            None => {
                violation = Some(format!("seed {seed}: no leader after settle window"));
            }
            Some(leader) => {
                for node in &nodes {
                    if (node.applied, node.machine.state())
                        != (leader.applied, leader.machine.state())
                    {
                        violation = Some(format!(
                            "seed {seed}: node {} diverged from leader {} (applied {} vs {})",
                            node.id, leader.id, node.applied, leader.applied
                        ));
                        break;
                    }
                }
                if violation.is_none() {
                    for (key, value) in &acked {
                        let missing = nodes.iter().any(|n| n.machine.kv().get(key) != Some(value));
                        if missing {
                            acknowledged_writes_lost += 1;
                        }
                    }
                    if acknowledged_writes_lost > 0 {
                        violation = Some(format!(
                            "seed {seed}: lost {acknowledged_writes_lost} of {} acknowledged writes",
                            acked.len()
                        ));
                    }
                }
            }
        }
    }

    PowerLossReport {
        seed,
        power_losses,
        full_cluster_power_losses,
        acknowledged_writes: acked.len() as u64,
        acknowledged_writes_lost,
        recovery_errors,
        violation,
    }
}

#[allow(clippy::too_many_arguments)]
fn step_node(
    node: &mut Node,
    clients: &mut [Client],
    acked: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    network: &SimNetwork,
    rng: &mut SplitMix64,
    now: u64,
    node_idx: usize,
    input: Input,
    snapshot_every: u64,
    power_losses: &mut u64,
) -> Result<Option<Option<NodeId>>, String> {
    let Some(raft) = node.raft.as_mut() else {
        return Ok(None);
    };
    let outputs = match raft.step(now, input) {
        Ok(outputs) => outputs,
        Err(err) => {
            return handle_disk_error(node, network, rng, now, power_losses, err).map(|()| None);
        }
    };
    let mut not_leader = None;
    for output in outputs {
        if node.raft.is_none() {
            return Ok(None);
        }
        match output {
            Output::Send { to, mut message } => {
                if let Some(RaftMessageKind::InstallSnapshot(install)) = &mut message.message {
                    match node.machine.ship(&install.data) {
                        Ok(data) => install.data = data,
                        Err(err) => {
                            return handle_disk_error(node, network, rng, now, power_losses, err)
                                .map(|()| None);
                        }
                    }
                }
                node.endpoint.send(to, message.encode_to_vec());
            }
            Output::Apply { index, data } => {
                if let Err(err) = node.machine.apply(index, &data) {
                    return handle_disk_error(node, network, rng, now, power_losses, err)
                        .map(|()| None);
                }
                node.applied = index;
                if let Ok(command) = Command::decode(data.as_slice())
                    && let Some(c) = command.client_id.checked_sub(1).map(|c| c as usize)
                    && let Some(client) = clients.get_mut(c)
                    && client.pending.as_ref().is_some_and(|p| {
                        p.op_id == command.op_id && p.accepted_by == Some(node_idx)
                    })
                {
                    let pending = client.pending.take().expect("checked");
                    acked.insert(pending.key, pending.value);
                    client.next_at = now + rng.below(10);
                }
            }
            Output::Restore { index, data } => {
                if let Err(err) = node.machine.restore(&data) {
                    return handle_disk_error(node, network, rng, now, power_losses, err)
                        .map(|()| None);
                }
                node.applied = index;
            }
            Output::NotLeader { leader } => not_leader = Some(leader),
            Output::ChangeRefused | Output::ReadReady { .. } => {}
        }
    }
    if let Some(raft) = &node.raft
        && node.applied >= raft.snapshot_index() + snapshot_every
    {
        let index = node.applied;
        let data = match node.machine.snapshot() {
            Ok(data) => data,
            Err(err) => {
                return handle_disk_error(node, network, rng, now, power_losses, err)
                    .map(|()| None);
            }
        };
        step_node(
            node,
            clients,
            acked,
            network,
            rng,
            now,
            node_idx,
            Input::Snapshot { index, data },
            snapshot_every,
            power_losses,
        )?;
    }
    Ok(not_leader)
}

fn handle_disk_error(
    node: &mut Node,
    network: &SimNetwork,
    rng: &mut SplitMix64,
    now: u64,
    power_losses: &mut u64,
    err: std::io::Error,
) -> Result<(), String> {
    if node.crash_by.is_none() {
        return Err(format!("unexpected disk error on node {}: {err}", node.id));
    }
    if let Some(raft) = node.raft.take() {
        let mut disk = raft.into_disk();
        disk.crash();
        node.parked = Some(disk);
        node.restart_at = now + 80 + rng.below(350);
        node.crash_by = None;
        network.set_down(node.id, true);
        *power_losses += 1;
    }
    Ok(())
}
