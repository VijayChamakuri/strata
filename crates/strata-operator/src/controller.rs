use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::{Pod, Service};
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kube::api::{Api, DeleteParams, ListParams, Patch, PatchParams, PostParams};
use kube::runtime::Controller;
use kube::runtime::controller::Action as Requeue;
use kube::runtime::reflector::ObjectRef;
use kube::runtime::watcher::Config as WatcherConfig;
use kube::{Client, ResourceExt};
use serde_json::json;
use strata_proto::v1::{Member, MembershipRequest, StatusRequest};
use strata_server::cluster_client;

use crate::crd::{StrataCluster, StrataClusterStatus};
use crate::reconcile::{Action, ClusterState, NodeStatus, PodState, decide};
use crate::resources::{self, CONTAINER_NAME, pod_client_addr, pod_peer_addr};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("kubernetes error: {0}")]
    Kube(#[from] kube::Error),
    #[error("cluster rpc error: {0}")]
    Rpc(String),
}

struct Context {
    client: Client,
}

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::try_default().await?;
    let clusters: Api<StrataCluster> = Api::all(client.clone());
    let sts: Api<StatefulSet> = Api::all(client.clone());
    let pods: Api<Pod> = Api::all(client.clone());
    let ctx = Arc::new(Context { client });
    Controller::new(clusters, WatcherConfig::default())
        .owns(sts, WatcherConfig::default())
        .watches(
            pods,
            WatcherConfig::default().labels("app.kubernetes.io/name=strata"),
            |pod| {
                let cluster = pod.labels().get("strata.io/cluster")?;
                let ns = pod.namespace()?;
                Some(ObjectRef::new(cluster).within(&ns))
            },
        )
        .run(reconcile, error_policy, ctx)
        .for_each(|res| async move {
            if let Err(err) = res {
                eprintln!("reconcile error: {err}");
            }
        })
        .await;
    Ok(())
}

fn error_policy(_cluster: Arc<StrataCluster>, err: &Error, _ctx: Arc<Context>) -> Requeue {
    eprintln!("reconcile failed: {err}");
    Requeue::requeue(Duration::from_secs(2))
}

async fn ensure_base_resources(
    client: &Client,
    cluster: &StrataCluster,
    namespace: &str,
) -> Result<StatefulSet, Error> {
    let name = cluster.name_any();
    let services: Api<Service> = Api::namespaced(client.clone(), namespace);
    let peer_name = resources::peer_service_name(&name);
    if services.get_opt(&peer_name).await?.is_none() {
        services
            .create(
                &PostParams::default(),
                &resources::headless_service(cluster, namespace),
            )
            .await?;
    }
    if services.get_opt(&name).await?.is_none() {
        services
            .create(
                &PostParams::default(),
                &resources::client_service(cluster, namespace),
            )
            .await?;
    }
    let pdbs: Api<PodDisruptionBudget> = Api::namespaced(client.clone(), namespace);
    if pdbs.get_opt(&name).await?.is_none() {
        pdbs.create(&PostParams::default(), &resources::pdb(cluster, namespace))
            .await?;
    }
    let sts_api: Api<StatefulSet> = Api::namespaced(client.clone(), namespace);
    match sts_api.get_opt(&name).await? {
        Some(mut existing) => {
            let mut changed = false;
            if let Some(container) = existing
                .spec
                .template
                .spec
                .as_mut()
                .and_then(|s| s.containers.iter_mut().find(|c| c.name == CONTAINER_NAME))
            {
                if container.image.as_deref() != Some(cluster.spec.image.as_str()) {
                    container.image = Some(cluster.spec.image.clone());
                    changed = true;
                }
                if container.resources != cluster.spec.resources {
                    container.resources = cluster.spec.resources.clone();
                    changed = true;
                }
            }
            if changed {
                existing = sts_api
                    .replace(&name, &PostParams::default(), &existing)
                    .await?;
            }
            Ok(existing)
        }
        None => Ok(sts_api
            .create(
                &PostParams::default(),
                &resources::statefulset(cluster, namespace, 3),
            )
            .await?),
    }
}

async fn poll_node_status(addr: &str) -> Option<NodeStatus> {
    let mut client = cluster_client(addr).ok()?;
    let resp = tokio::time::timeout(Duration::from_millis(500), client.status(StatusRequest {}))
        .await
        .ok()?
        .ok()?
        .into_inner();
    let membership = resp.committed_membership.unwrap_or_default();
    Some(NodeStatus {
        node_id: resp.node_id,
        leader: resp.leader,
        term: resp.term,
        commit: resp.commit,
        applied: resp.applied,
        voters: membership
            .voters
            .into_iter()
            .map(|m| (m.id, m.addr))
            .collect(),
        joint: !membership.old_voters.is_empty(),
    })
}

async fn collect_pods(
    client: &Client,
    cluster_name: &str,
    namespace: &str,
) -> Result<Vec<PodState>, Error> {
    let pod_api: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let list = pod_api
        .list(&ListParams::default().labels(&format!("strata.io/cluster={cluster_name}")))
        .await?;
    let mut pods = Vec::new();
    for pod in list.items {
        let name = pod.name_any();
        let Some(ordinal) = name
            .rsplit_once('-')
            .and_then(|(_, s)| s.parse::<usize>().ok())
        else {
            continue;
        };
        let image = pod
            .spec
            .as_ref()
            .and_then(|s| s.containers.iter().find(|c| c.name == CONTAINER_NAME))
            .and_then(|c| c.image.clone())
            .unwrap_or_default();
        let ready = pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .is_some_and(|conds| {
                conds
                    .iter()
                    .any(|c| c.type_ == "Ready" && c.status == "True")
            });
        let terminating = pod.metadata.deletion_timestamp.is_some();
        let status = if !terminating {
            poll_node_status(&pod_client_addr(cluster_name, namespace, ordinal)).await
        } else {
            None
        };
        pods.push(PodState {
            ordinal,
            name,
            peer_addr: pod_peer_addr(cluster_name, namespace, ordinal),
            image,
            ready,
            terminating,
            status,
        });
    }
    pods.sort_by_key(|p| p.ordinal);

    // Re-poll followers lagging behind the leader commit read later in the same pass.
    let leader_commit = pods
        .iter()
        .filter_map(|p| p.status.as_ref().filter(|s| s.leader))
        .max_by_key(|s| s.term)
        .map(|s| s.commit);
    if let Some(target) = leader_commit {
        for pod in &mut pods {
            let lagging = pod
                .status
                .as_ref()
                .is_some_and(|s| !s.leader && s.applied < target);
            if pod.ready
                && !pod.terminating
                && lagging
                && let Some(fresh) =
                    poll_node_status(&pod_client_addr(cluster_name, namespace, pod.ordinal)).await
            {
                pod.status = Some(fresh);
            }
        }
    }
    Ok(pods)
}

async fn reconcile(cluster: Arc<StrataCluster>, ctx: Arc<Context>) -> Result<Requeue, Error> {
    let name = cluster.name_any();
    let namespace = cluster.namespace().unwrap_or_else(|| "default".to_string());
    let mut sts = ensure_base_resources(&ctx.client, &cluster, &namespace).await?;
    let sts_replicas = sts.spec.replicas.unwrap_or(0) as usize;
    let pods = collect_pods(&ctx.client, &name, &namespace).await?;
    let state = ClusterState {
        desired_replicas: cluster.spec.replicas.max(0) as usize,
        desired_image: cluster.spec.image.clone(),
        sts_replicas,
        pods,
    };
    let plan = decide(&state);

    match &plan.action {
        Action::None | Action::Wait => {}
        Action::ScaleStatefulSet(replicas) => {
            sts.spec.replicas = Some(*replicas as i32);
            let sts_api: Api<StatefulSet> = Api::namespaced(ctx.client.clone(), &namespace);
            sts_api.replace(&name, &PostParams::default(), &sts).await?;
        }
        Action::ChangeMembership { leader_pod, voters } => {
            let ordinal: usize = leader_pod
                .rsplit_once('-')
                .and_then(|(_, s)| s.parse().ok())
                .ok_or_else(|| Error::Rpc(format!("invalid leader pod {leader_pod}")))?;
            let addr = pod_client_addr(&name, &namespace, ordinal);
            let mut client = cluster_client(&addr).map_err(|e| Error::Rpc(e.to_string()))?;
            let req = MembershipRequest {
                voters: voters
                    .iter()
                    .map(|(id, addr)| Member {
                        id: *id,
                        addr: addr.clone(),
                    })
                    .collect(),
            };
            let resp = tokio::time::timeout(Duration::from_secs(5), client.change_membership(req))
                .await
                .map_err(|_| Error::Rpc("membership change timed out".to_string()))?
                .map_err(|e| Error::Rpc(e.to_string()))?
                .into_inner();
            if !resp.ok {
                return Err(Error::Rpc(format!(
                    "membership change refused (leader hint {})",
                    resp.leader_hint
                )));
            }
        }
        Action::DeletePod(pod_name) => {
            let pod_api: Api<Pod> = Api::namespaced(ctx.client.clone(), &namespace);
            pod_api.delete(pod_name, &DeleteParams::default()).await?;
        }
    }

    let new_status = StrataClusterStatus {
        phase: plan.phase,
        ready_replicas: plan.ready_replicas,
        current_leader: plan.current_leader,
        observed_generation: cluster.metadata.generation,
    };
    if cluster.status.as_ref() != Some(&new_status) {
        let clusters: Api<StrataCluster> = Api::namespaced(ctx.client.clone(), &namespace);
        clusters
            .patch_status(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({ "status": new_status })),
            )
            .await?;
    }

    Ok(match plan.action {
        Action::None => Requeue::requeue(Duration::from_secs(5)),
        _ => Requeue::requeue(Duration::from_secs(1)),
    })
}
