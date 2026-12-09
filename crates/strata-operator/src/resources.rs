use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{
    StatefulSet, StatefulSetPersistentVolumeClaimRetentionPolicy, StatefulSetSpec,
    StatefulSetUpdateStrategy,
};
use k8s_openapi::api::core::v1::{
    Container, ContainerPort, EnvVar, EnvVarSource, HTTPGetAction, ObjectFieldSelector,
    PersistentVolumeClaim, PersistentVolumeClaimSpec, PodSecurityContext, PodSpec, PodTemplateSpec,
    Probe, Service, ServicePort, ServiceSpec, VolumeMount, VolumeResourceRequirements,
};
use k8s_openapi::api::policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::Resource;

use crate::crd::StrataCluster;

pub const CLIENT_PORT: i32 = 7101;
pub const PEER_PORT: i32 = 7111;
pub const METRICS_PORT: i32 = 9201;
pub const CONTAINER_NAME: &str = "strata";
const NONROOT_UID: i64 = 65532;

pub fn labels(cluster: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/name".to_string(), "strata".to_string()),
        ("strata.io/cluster".to_string(), cluster.to_string()),
    ])
}

pub fn peer_service_name(cluster: &str) -> String {
    format!("{cluster}-peers")
}

pub fn pod_peer_addr(cluster: &str, namespace: &str, ordinal: usize) -> String {
    format!(
        "{cluster}-{ordinal}.{}.{namespace}.svc.cluster.local:{PEER_PORT}",
        peer_service_name(cluster)
    )
}

pub fn pod_client_addr(cluster: &str, namespace: &str, ordinal: usize) -> String {
    format!(
        "{cluster}-{ordinal}.{}.{namespace}.svc.cluster.local:{CLIENT_PORT}",
        peer_service_name(cluster)
    )
}

fn owner_ref(cluster: &StrataCluster) -> OwnerReference {
    cluster
        .controller_owner_ref(&())
        .expect("StrataCluster has name and uid")
}

fn meta(cluster: &StrataCluster, name: String, namespace: &str) -> ObjectMeta {
    let cluster_name = cluster.metadata.name.as_deref().unwrap_or_default();
    ObjectMeta {
        name: Some(name),
        namespace: Some(namespace.to_string()),
        labels: Some(labels(cluster_name)),
        owner_references: Some(vec![owner_ref(cluster)]),
        ..ObjectMeta::default()
    }
}

pub fn headless_service(cluster: &StrataCluster, namespace: &str) -> Service {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    Service {
        metadata: meta(cluster, peer_service_name(name), namespace),
        spec: Some(ServiceSpec {
            cluster_ip: Some("None".to_string()),
            publish_not_ready_addresses: Some(true),
            selector: Some(labels(name)),
            ports: Some(vec![
                ServicePort {
                    name: Some("peer".to_string()),
                    port: PEER_PORT,
                    ..ServicePort::default()
                },
                ServicePort {
                    name: Some("client".to_string()),
                    port: CLIENT_PORT,
                    ..ServicePort::default()
                },
                ServicePort {
                    name: Some("metrics".to_string()),
                    port: METRICS_PORT,
                    ..ServicePort::default()
                },
            ]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

pub fn client_service(cluster: &StrataCluster, namespace: &str) -> Service {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    Service {
        metadata: meta(cluster, name.to_string(), namespace),
        spec: Some(ServiceSpec {
            selector: Some(labels(name)),
            ports: Some(vec![
                ServicePort {
                    name: Some("client".to_string()),
                    port: CLIENT_PORT,
                    ..ServicePort::default()
                },
                ServicePort {
                    name: Some("metrics".to_string()),
                    port: METRICS_PORT,
                    ..ServicePort::default()
                },
            ]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

pub fn pdb(cluster: &StrataCluster, namespace: &str) -> PodDisruptionBudget {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    PodDisruptionBudget {
        metadata: meta(cluster, name.to_string(), namespace),
        spec: Some(PodDisruptionBudgetSpec {
            max_unavailable: Some(IntOrString::Int(1)),
            selector: Some(LabelSelector {
                match_labels: Some(labels(name)),
                ..LabelSelector::default()
            }),
            ..PodDisruptionBudgetSpec::default()
        }),
        ..PodDisruptionBudget::default()
    }
}

pub fn statefulset(cluster: &StrataCluster, namespace: &str, replicas: i32) -> StatefulSet {
    let name = cluster.metadata.name.as_deref().unwrap_or_default();
    let bootstrap_peers = (0..3)
        .map(|ord| format!("{}={}", ord + 1, pod_peer_addr(name, namespace, ord)))
        .collect::<Vec<_>>()
        .join(",");
    let client_service = format!("{name}.{namespace}.svc.cluster.local:{CLIENT_PORT}");
    let env = vec![
        EnvVar {
            name: "STRATA_POD_NAME".to_string(),
            value_from: Some(EnvVarSource {
                field_ref: Some(ObjectFieldSelector {
                    field_path: "metadata.name".to_string(),
                    ..ObjectFieldSelector::default()
                }),
                ..EnvVarSource::default()
            }),
            ..EnvVar::default()
        },
        env_var("STRATA_NODE_ID", "auto"),
        env_var("STRATA_CLIENT_ADDR", &format!("0.0.0.0:{CLIENT_PORT}")),
        env_var("STRATA_PEER_ADDR", &format!("0.0.0.0:{PEER_PORT}")),
        env_var("STRATA_METRICS_ADDR", &format!("0.0.0.0:{METRICS_PORT}")),
        env_var("STRATA_DATA_DIR", "/data"),
        env_var("STRATA_PEERS", &bootstrap_peers),
        env_var("STRATA_CLIENT_SERVICE", &client_service),
    ];
    let container = Container {
        name: CONTAINER_NAME.to_string(),
        image: Some(cluster.spec.image.clone()),
        image_pull_policy: Some("IfNotPresent".to_string()),
        ports: Some(vec![
            ContainerPort {
                name: Some("client".to_string()),
                container_port: CLIENT_PORT,
                ..ContainerPort::default()
            },
            ContainerPort {
                name: Some("peer".to_string()),
                container_port: PEER_PORT,
                ..ContainerPort::default()
            },
            ContainerPort {
                name: Some("metrics".to_string()),
                container_port: METRICS_PORT,
                ..ContainerPort::default()
            },
        ]),
        env: Some(env),
        resources: cluster.spec.resources.clone(),
        readiness_probe: Some(Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/readyz".to_string()),
                port: IntOrString::Int(METRICS_PORT),
                ..HTTPGetAction::default()
            }),
            initial_delay_seconds: Some(1),
            period_seconds: Some(2),
            ..Probe::default()
        }),
        liveness_probe: Some(Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/healthz".to_string()),
                port: IntOrString::Int(METRICS_PORT),
                ..HTTPGetAction::default()
            }),
            initial_delay_seconds: Some(5),
            period_seconds: Some(5),
            ..Probe::default()
        }),
        volume_mounts: Some(vec![VolumeMount {
            name: "data".to_string(),
            mount_path: "/data".to_string(),
            ..VolumeMount::default()
        }]),
        ..Container::default()
    };
    let pvc = PersistentVolumeClaim {
        metadata: ObjectMeta {
            name: Some("data".to_string()),
            ..ObjectMeta::default()
        },
        spec: Some(PersistentVolumeClaimSpec {
            access_modes: Some(vec!["ReadWriteOnce".to_string()]),
            resources: Some(VolumeResourceRequirements {
                requests: Some(BTreeMap::from([(
                    "storage".to_string(),
                    Quantity(cluster.spec.storage_size.clone()),
                )])),
                ..VolumeResourceRequirements::default()
            }),
            ..PersistentVolumeClaimSpec::default()
        }),
        ..PersistentVolumeClaim::default()
    };
    StatefulSet {
        metadata: meta(cluster, name.to_string(), namespace),
        spec: StatefulSetSpec {
            service_name: Some(peer_service_name(name)),
            replicas: Some(replicas),
            pod_management_policy: Some("Parallel".to_string()),
            // OnDelete lets the operator restart followers first and the leader last.
            update_strategy: Some(StatefulSetUpdateStrategy {
                type_: Some("OnDelete".to_string()),
                ..StatefulSetUpdateStrategy::default()
            }),
            persistent_volume_claim_retention_policy: Some(
                StatefulSetPersistentVolumeClaimRetentionPolicy {
                    when_deleted: Some("Retain".to_string()),
                    when_scaled: Some("Delete".to_string()),
                },
            ),
            selector: LabelSelector {
                match_labels: Some(labels(name)),
                ..LabelSelector::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels(name)),
                    ..ObjectMeta::default()
                }),
                spec: Some(PodSpec {
                    security_context: Some(PodSecurityContext {
                        run_as_non_root: Some(true),
                        run_as_user: Some(NONROOT_UID),
                        run_as_group: Some(NONROOT_UID),
                        fs_group: Some(NONROOT_UID),
                        ..PodSecurityContext::default()
                    }),
                    termination_grace_period_seconds: Some(10),
                    containers: vec![container],
                    ..PodSpec::default()
                }),
            },
            volume_claim_templates: Some(vec![pvc]),
            ..StatefulSetSpec::default()
        },
        ..StatefulSet::default()
    }
}

fn env_var(name: &str, value: &str) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value: Some(value.to_string()),
        ..EnvVar::default()
    }
}
