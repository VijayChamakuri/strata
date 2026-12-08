use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use strata_core::{Clock, Envelope, Network, NodeId, SplitMix64};

use crate::SimClock;

#[derive(Debug, Clone, Copy, Default)]
pub struct NetworkFaults {
    pub drop_per_mille: u64,
    pub duplicate_per_mille: u64,
    pub spike_per_mille: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NetworkStats {
    pub dropped: u64,
    pub duplicated: u64,
}

struct State {
    clock: SimClock,
    rng: SplitMix64,
    max_delay_ms: u64,
    faults: NetworkFaults,
    next_seq: u64,
    in_flight: BTreeMap<(u64, u64), Envelope>,
    groups: BTreeMap<NodeId, usize>,
    down: BTreeSet<NodeId>,
    stats: NetworkStats,
}

impl State {
    fn chance(&mut self, per_mille: u64) -> bool {
        per_mille > 0 && self.rng.below(1000) < per_mille
    }

    fn blocked(&self, envelope: &Envelope) -> bool {
        self.down.contains(&envelope.to)
            || (!self.groups.is_empty()
                && self.groups.get(&envelope.from) != self.groups.get(&envelope.to))
    }
}

#[derive(Clone)]
pub struct SimNetwork {
    state: Rc<RefCell<State>>,
}

impl SimNetwork {
    pub fn new(seed: u64, clock: SimClock, max_delay_ms: u64) -> Self {
        Self {
            state: Rc::new(RefCell::new(State {
                clock,
                rng: SplitMix64::new(seed),
                max_delay_ms: max_delay_ms.max(1),
                faults: NetworkFaults::default(),
                next_seq: 0,
                in_flight: BTreeMap::new(),
                groups: BTreeMap::new(),
                down: BTreeSet::new(),
                stats: NetworkStats::default(),
            })),
        }
    }

    pub fn endpoint(&self, id: NodeId) -> SimEndpoint {
        SimEndpoint {
            id,
            network: self.clone(),
        }
    }

    pub fn set_faults(&self, faults: NetworkFaults) {
        self.state.borrow_mut().faults = faults;
    }

    pub fn partition(&self, groups: &[&[NodeId]]) {
        self.state.borrow_mut().groups = groups
            .iter()
            .enumerate()
            .flat_map(|(group, nodes)| nodes.iter().map(move |&node| (node, group)))
            .collect();
    }

    pub fn heal(&self) {
        self.state.borrow_mut().groups.clear();
    }

    pub fn set_down(&self, id: NodeId, down: bool) {
        let down_nodes = &mut self.state.borrow_mut().down;
        if down {
            down_nodes.insert(id);
        } else {
            down_nodes.remove(&id);
        }
    }

    pub fn stats(&self) -> NetworkStats {
        self.state.borrow().stats
    }
}

pub struct SimEndpoint {
    id: NodeId,
    network: SimNetwork,
}

impl Network for SimEndpoint {
    fn send(&mut self, to: NodeId, payload: Vec<u8>) {
        let state = &mut *self.network.state.borrow_mut();
        if state.chance(state.faults.drop_per_mille) {
            state.stats.dropped += 1;
            return;
        }
        let copies = if state.chance(state.faults.duplicate_per_mille) {
            state.stats.duplicated += 1;
            2
        } else {
            1
        };
        for _ in 0..copies {
            let max_delay = if state.chance(state.faults.spike_per_mille) {
                state.max_delay_ms * 10
            } else {
                state.max_delay_ms
            };
            let deliver_at = state.clock.now_ms() + 1 + state.rng.below(max_delay);
            let seq = state.next_seq;
            state.next_seq += 1;
            let envelope = Envelope {
                from: self.id,
                to,
                payload: payload.clone(),
            };
            state.in_flight.insert((deliver_at, seq), envelope);
        }
    }

    fn recv(&mut self) -> Option<Envelope> {
        let state = &mut *self.network.state.borrow_mut();
        let now = state.clock.now_ms();
        loop {
            let key = state
                .in_flight
                .iter()
                .take_while(|((at, _), _)| *at <= now)
                .find(|(_, envelope)| envelope.to == self.id)
                .map(|(key, _)| *key)?;
            let envelope = state.in_flight.remove(&key)?;
            if !state.blocked(&envelope) {
                return Some(envelope);
            }
            state.stats.dropped += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delivery_trace(seed: u64) -> Vec<(u64, Envelope)> {
        let clock = SimClock::default();
        let network = SimNetwork::new(seed, clock.clone(), 50);
        let mut nodes: Vec<SimEndpoint> = (1..=3).map(|id| network.endpoint(id)).collect();
        for round in 0..20u8 {
            for (i, node) in nodes.iter_mut().enumerate() {
                let to = (i as u64 + 1) % 3 + 1;
                node.send(to, vec![round, i as u8]);
            }
        }
        let mut trace = Vec::new();
        for _ in 0..=60 {
            for node in &mut nodes {
                while let Some(envelope) = node.recv() {
                    trace.push((clock.now_ms(), envelope));
                }
            }
            clock.advance(1);
        }
        trace
    }

    #[test]
    fn same_seed_same_delivery_sequence() {
        let first = delivery_trace(42);
        assert_eq!(first.len(), 60);
        assert_eq!(first, delivery_trace(42));
    }

    #[test]
    fn different_seeds_differ() {
        assert_ne!(delivery_trace(1), delivery_trace(2));
    }

    #[test]
    fn nothing_delivered_before_time_advances() {
        let clock = SimClock::default();
        let network = SimNetwork::new(0, clock.clone(), 10);
        let mut a = network.endpoint(1);
        let mut b = network.endpoint(2);
        a.send(2, b"ping".to_vec());
        assert_eq!(b.recv(), None);
        clock.advance(10);
        let envelope = b.recv().unwrap();
        assert_eq!((envelope.from, envelope.payload), (1, b"ping".to_vec()));
        assert_eq!(a.recv(), None);
    }

    fn pair(seed: u64, faults: NetworkFaults) -> (SimClock, SimNetwork, SimEndpoint, SimEndpoint) {
        let clock = SimClock::default();
        let network = SimNetwork::new(seed, clock.clone(), 10);
        network.set_faults(faults);
        let (a, b) = (network.endpoint(1), network.endpoint(2));
        (clock, network, a, b)
    }

    fn drain(clock: &SimClock, endpoint: &mut SimEndpoint, millis: u64) -> Vec<Vec<u8>> {
        let mut received = Vec::new();
        for _ in 0..millis {
            clock.advance(1);
            while let Some(envelope) = endpoint.recv() {
                received.push(envelope.payload);
            }
        }
        received
    }

    #[test]
    fn drop_loses_messages() {
        let faults = NetworkFaults {
            drop_per_mille: 1000,
            ..NetworkFaults::default()
        };
        let (clock, network, mut a, mut b) = pair(1, faults);
        for i in 0..10 {
            a.send(2, vec![i]);
        }
        assert!(drain(&clock, &mut b, 20).is_empty());
        assert_eq!(network.stats().dropped, 10);
    }

    #[test]
    fn duplicate_delivers_twice() {
        let faults = NetworkFaults {
            duplicate_per_mille: 1000,
            ..NetworkFaults::default()
        };
        let (clock, network, mut a, mut b) = pair(2, faults);
        a.send(2, b"x".to_vec());
        assert_eq!(
            drain(&clock, &mut b, 20),
            vec![b"x".to_vec(), b"x".to_vec()]
        );
        assert_eq!(network.stats().duplicated, 1);
    }

    #[test]
    fn delay_spikes_reorder_messages() {
        let faults = NetworkFaults {
            spike_per_mille: 500,
            ..NetworkFaults::default()
        };
        let (clock, _, mut a, mut b) = pair(3, faults);
        for i in 0..50 {
            a.send(2, vec![i]);
        }
        let received = drain(&clock, &mut b, 101);
        assert_eq!(received.len(), 50);
        assert!(received.windows(2).any(|w| w[0] > w[1]));
    }

    #[test]
    fn partition_and_down_drop_at_delivery_time() {
        let (clock, network, mut a, mut b) = pair(4, NetworkFaults::default());
        let mut c = network.endpoint(3);
        a.send(2, b"before".to_vec());
        network.partition(&[&[1], &[2, 3]]);
        c.send(2, b"same side".to_vec());
        assert_eq!(drain(&clock, &mut b, 20), vec![b"same side".to_vec()]);
        network.heal();
        a.send(2, b"healed".to_vec());
        network.set_down(2, true);
        assert!(drain(&clock, &mut b, 20).is_empty());
        network.set_down(2, false);
        a.send(2, b"up".to_vec());
        assert_eq!(drain(&clock, &mut b, 20), vec![b"up".to_vec()]);
        assert_eq!(network.stats().dropped, 2);
    }
}
