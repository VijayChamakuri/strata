use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use strata_core::{Clock, Envelope, Network, NodeId};

use crate::{SimClock, SplitMix64};

struct State {
    clock: SimClock,
    rng: SplitMix64,
    max_delay_ms: u64,
    next_seq: u64,
    in_flight: BTreeMap<(u64, u64), Envelope>,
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
                next_seq: 0,
                in_flight: BTreeMap::new(),
            })),
        }
    }

    pub fn endpoint(&self, id: NodeId) -> SimEndpoint {
        SimEndpoint {
            id,
            network: self.clone(),
        }
    }
}

pub struct SimEndpoint {
    id: NodeId,
    network: SimNetwork,
}

impl Network for SimEndpoint {
    fn send(&mut self, to: NodeId, payload: Vec<u8>) {
        let state = &mut *self.network.state.borrow_mut();
        let delay = 1 + state.rng.below(state.max_delay_ms);
        let deliver_at = state.clock.now_ms() + delay;
        let seq = state.next_seq;
        state.next_seq += 1;
        state.in_flight.insert(
            (deliver_at, seq),
            Envelope {
                from: self.id,
                to,
                payload,
            },
        );
    }

    fn recv(&mut self) -> Option<Envelope> {
        let mut state = self.network.state.borrow_mut();
        let now = state.clock.now_ms();
        let key = state
            .in_flight
            .iter()
            .take_while(|((at, _), _)| *at <= now)
            .find(|(_, envelope)| envelope.to == self.id)
            .map(|(key, _)| *key)?;
        state.in_flight.remove(&key)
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
}
