use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use strata_check::{Kind, Operation, Outcome};
use strata_core::{NodeId, SplitMix64};
use strata_proto::v1::{GetRequest, PutRequest, StatusRequest, StatusResponse};
use strata_server::cluster_client;
use tokio::task::JoinHandle;

pub const KEYS: [&str; 3] = ["a", "b", "c"];

#[derive(Clone)]
pub struct Workload {
    addrs: Arc<BTreeMap<NodeId, String>>,
    pub history: Arc<Mutex<Vec<Operation>>>,
    start: Instant,
    running: Arc<AtomicBool>,
    leaders: Arc<Mutex<BTreeMap<u64, BTreeSet<NodeId>>>>,
}

pub async fn status(addr: &str) -> Option<StatusResponse> {
    let mut client = cluster_client(addr).ok()?;
    Some(client.status(StatusRequest {}).await.ok()?.into_inner())
}

impl Workload {
    pub fn new(addrs: BTreeMap<NodeId, String>) -> Self {
        Self {
            addrs: Arc::new(addrs),
            history: Arc::default(),
            start: Instant::now(),
            running: Arc::new(AtomicBool::new(true)),
            leaders: Arc::default(),
        }
    }

    fn micros(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }

    fn next(&self, id: NodeId) -> NodeId {
        let ids: Vec<NodeId> = self.addrs.keys().copied().collect();
        ids[(ids.iter().position(|&i| i == id).unwrap_or(0) + 1) % ids.len()]
    }

    pub fn spawn(&self, clients: u64) -> Vec<JoinHandle<()>> {
        let sampler = self.clone();
        let mut handles = vec![tokio::spawn(async move { sampler.sample_leaders().await })];
        for id in 1..=clients {
            let client = self.clone();
            handles.push(tokio::spawn(async move { client.run_client(id).await }));
        }
        handles
    }

    pub async fn stop(&self, handles: Vec<JoinHandle<()>>) {
        self.running.store(false, Ordering::SeqCst);
        for handle in handles {
            handle.await.expect("workload task panicked");
        }
    }

    async fn sample_leaders(self) {
        while self.running.load(Ordering::SeqCst) {
            for addr in self.addrs.values() {
                if let Some(status) = status(addr).await.filter(|s| s.leader) {
                    self.leaders
                        .lock()
                        .unwrap()
                        .entry(status.term)
                        .or_default()
                        .insert(status.node_id);
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub fn terms_with_two_leaders(&self) -> usize {
        self.leaders
            .lock()
            .unwrap()
            .values()
            .filter(|leaders| leaders.len() > 1)
            .count()
    }

    async fn attempt(
        &self,
        node: NodeId,
        put: Option<&PutRequest>,
        key: &str,
    ) -> Result<(bool, u64, Option<Vec<u8>>), ()> {
        let mut client = cluster_client(&self.addrs[&node]).map_err(|_| ())?;
        if let Some(put) = put {
            let response = client.put(put.clone()).await.map_err(|_| ())?.into_inner();
            return Ok((response.ok, response.leader_hint, None));
        }
        let request = GetRequest {
            client_id: 0,
            op_id: 0,
            key: key.into(),
        };
        let response = client.get(request).await.map_err(|_| ())?.into_inner();
        Ok((
            response.ok,
            response.leader_hint,
            response.found.then_some(response.value),
        ))
    }

    async fn run_client(self, id: u64) {
        let mut rng = SplitMix64::new(id);
        let mut leader = *self.addrs.keys().next().expect("cluster has nodes");
        let mut op_id = 0;
        while self.running.load(Ordering::SeqCst) {
            op_id += 1;
            let key = KEYS[rng.below(KEYS.len() as u64) as usize];
            let value = format!("{id}.{op_id}").into_bytes();
            let put = (rng.below(2) == 0).then(|| PutRequest {
                client_id: id,
                op_id,
                key: key.into(),
                value: value.clone(),
            });
            let call = self.micros();
            let (mut outcome, mut maybe_applied) = (None, false);
            for _ in 0..4 {
                match self.attempt(leader, put.as_ref(), key).await {
                    Ok((true, _, read)) => {
                        outcome = Some(read);
                        break;
                    }
                    Ok((false, hint, _)) if hint != 0 => leader = hint,
                    Ok(_) => leader = self.next(leader),
                    Err(()) => {
                        maybe_applied |= put.is_some();
                        leader = self.next(leader);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let ret = outcome.is_some().then(|| self.micros());
            let kind = match (&put, outcome) {
                (Some(_), _) => Kind::Put(value),
                (None, Some(read)) => Kind::Get(read),
                (None, None) => continue,
            };
            if ret.is_some() || maybe_applied {
                self.history.lock().unwrap().push(Operation {
                    client: id,
                    call,
                    ret,
                    key: key.into(),
                    kind,
                });
            }
        }
    }

    pub async fn leader(&self) -> Option<StatusResponse> {
        for addr in self.addrs.values() {
            if let Some(status) = status(addr).await.filter(|s| s.leader) {
                return Some(status);
            }
        }
        None
    }

    pub async fn converged(&self, voters: &[NodeId]) -> bool {
        let mut states = BTreeSet::new();
        for id in voters {
            let Some(status) = status(&self.addrs[id]).await else {
                return false;
            };
            states.insert((status.applied, status.state));
        }
        states.len() == 1
    }

    pub async fn final_reads(&self) -> BTreeMap<String, Option<Vec<u8>>> {
        let leader = self
            .leader()
            .await
            .expect("a leader after convergence")
            .node_id;
        let mut reads = BTreeMap::new();
        for key in KEYS {
            let call = self.micros();
            let (ok, _, read) = self.attempt(leader, None, key).await.expect("final read");
            assert!(ok, "final read refused");
            self.history.lock().unwrap().push(Operation {
                client: 0,
                call,
                ret: Some(self.micros()),
                key: key.into(),
                kind: Kind::Get(read.clone()),
            });
            reads.insert(key.to_string(), read);
        }
        reads
    }

    pub fn check(&self) -> Outcome {
        strata_check::check(&self.history.lock().unwrap(), 10_000_000)
    }

    pub fn counts(&self) -> (usize, usize) {
        let history = self.history.lock().unwrap();
        let completed = history.iter().filter(|op| op.ret.is_some()).count();
        (completed, history.len() - completed)
    }
}

pub fn lost_acknowledged_writes(
    history: &[Operation],
    finals: &BTreeMap<String, Option<Vec<u8>>>,
) -> usize {
    finals
        .iter()
        .filter(|(key, value)| {
            let puts: Vec<&Operation> = history
                .iter()
                .filter(|op| op.key == key.as_bytes() && matches!(op.kind, Kind::Put(_)))
                .collect();
            let Some(last) = puts
                .iter()
                .filter(|op| op.ret.is_some())
                .max_by_key(|op| op.ret)
            else {
                return false;
            };
            let writer = puts
                .iter()
                .find(|op| matches!((&op.kind, value.as_ref()), (Kind::Put(v), Some(f)) if v == f));
            writer.is_none_or(|w| w.ret.is_some_and(|ret| ret < last.call))
        })
        .count()
}
