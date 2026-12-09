#![forbid(unsafe_code)]

use std::env;
use std::error::Error;
use std::process::ExitCode;

use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_proto::v1::{
    CommitOffset, CreateTopic, Fetch, FetchOffset, GetRequest, JoinGroup, LeaveGroup, Member,
    MembershipRequest, Produce, PutRequest, Reply,
};
use strata_raft::RaftConfig;
use strata_server::{ClusterConfig, ClusterNode, FsDisk, Tracing, broker_client, cluster_client};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

const DEFAULT_CLIENT_ADDR: &str = "127.0.0.1:7101";
const DEFAULT_NODE_ID: u64 = 1;
const DEFAULT_DATA_DIR: &str = "./data/node-1";

const USAGE: &str = "usage: strata serve | strata health ADDR | strata append ADDR VALUE | strata read ADDR FROM_OFFSET MAX | strata kv put ADDR KEY VALUE | strata kv get ADDR KEY | strata members ADDR ID=PEER_ADDR,... | strata topic create ADDR NAME PARTITIONS delete|compact | strata produce ADDR TOPIC KEY VALUE | strata consume ADDR GROUP TOPIC";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve"] => serve().await,
        ["health", addr] => health(addr).await,
        ["append", addr, value] => append(addr, value).await,
        ["read", addr, from, max] => read(addr, from, max).await,
        ["kv", "put", addr, key, value] => kv_put(addr, key, value).await,
        ["kv", "get", addr, key] => kv_get(addr, key).await,
        ["members", addr, members] => change_members(addr, members).await,
        [
            "topic",
            "create",
            addr,
            name,
            partitions,
            cleanup @ ("delete" | "compact"),
        ] => create_topic(addr, name, partitions, cleanup == "compact").await,
        ["produce", addr, topic, key, value] => produce(addr, topic, key, value).await,
        ["consume", addr, group, topic] => consume(addr, group, topic).await,
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

async fn shutdown_signal() {
    let mut term = signal(SignalKind::terminate()).expect("sigterm handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

async fn metrics_listener(node_id: u64) -> Result<Option<TcpListener>, Box<dyn Error>> {
    let addr = match env::var("STRATA_METRICS_ADDR") {
        Ok(raw) if raw.is_empty() || raw == "off" => return Ok(None),
        Ok(raw) => raw,
        Err(_) => {
            let port = if (1..=99).contains(&node_id) {
                9200 + node_id
            } else {
                9201
            };
            format!("127.0.0.1:{port}")
        }
    };
    Ok(Some(TcpListener::bind(addr).await?))
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let addr = env_or("STRATA_CLIENT_ADDR", DEFAULT_CLIENT_ADDR);
    let node_id = match env::var("STRATA_NODE_ID") {
        Ok(raw) => raw.parse()?,
        Err(_) => DEFAULT_NODE_ID,
    };
    let _tracing = Tracing::init(node_id)?;
    let data_dir = env_or("STRATA_DATA_DIR", DEFAULT_DATA_DIR);
    let fsync: FsyncPolicy = env_or("STRATA_FSYNC", "always").parse()?;
    let group_commit = match env_or("STRATA_GROUP_COMMIT", "on").as_str() {
        "on" => true,
        "off" => false,
        other => {
            return Err(format!("STRATA_GROUP_COMMIT must be on or off, got {other:?}").into());
        }
    };
    let config = LogConfig {
        fsync,
        ..LogConfig::default()
    };
    if let Some(peers) = env::var("STRATA_PEERS")
        .ok()
        .filter(|peers| !peers.is_empty())
    {
        let peers = parse_members(&peers)?;
        let own = peers
            .iter()
            .find(|m| m.id == node_id)
            .map(|m| m.addr.clone());
        let peer_addr = env::var("STRATA_PEER_ADDR")
            .ok()
            .filter(|addr| !addr.is_empty())
            .or(own)
            .ok_or("STRATA_PEER_ADDR is required when this node is not in STRATA_PEERS")?;
        let client = TcpListener::bind(&addr).await?;
        let peer = TcpListener::bind(&peer_addr).await?;
        let metrics = metrics_listener(node_id).await?;
        let metrics_desc = metrics
            .as_ref()
            .and_then(|l| l.local_addr().ok())
            .map_or_else(|| "off".to_string(), |a| a.to_string());
        eprintln!(
            "strata node {node_id} serving on {} peer {} metrics {metrics_desc} with data in {data_dir}",
            client.local_addr()?,
            peer.local_addr()?
        );
        let config = ClusterConfig {
            id: node_id,
            peers,
            data_dir: data_dir.into(),
            raft: RaftConfig {
                log: config,
                ..RaftConfig::default()
            },
            group_commit,
        };
        let node = ClusterNode::start(config, client, peer, metrics)?;
        let stop = node.stopper();
        tokio::spawn(async move {
            shutdown_signal().await;
            stop();
        });
        node.wait().await?;
        return Ok(());
    }
    let log = Log::open(FsDisk::open(&data_dir)?, config)?;
    let listener = TcpListener::bind(&addr).await?;
    eprintln!(
        "strata node {node_id} serving on {} with data in {data_dir}",
        listener.local_addr()?
    );
    strata_server::serve(listener, node_id, log).await?;
    Ok(())
}

async fn health(addr: &str) -> Result<(), Box<dyn Error>> {
    let response = strata_server::health(addr).await?;
    println!("node_id={} version={}", response.node_id, response.version);
    Ok(())
}

async fn append(addr: &str, value: &str) -> Result<(), Box<dyn Error>> {
    let offset = strata_server::append(addr, value.as_bytes().to_vec()).await?;
    println!("{offset}");
    Ok(())
}

async fn read(addr: &str, from: &str, max: &str) -> Result<(), Box<dyn Error>> {
    for record in strata_server::read(addr, from.parse()?, max.parse()?).await? {
        println!(
            "{} {}",
            record.offset,
            String::from_utf8_lossy(&record.value)
        );
    }
    Ok(())
}

fn parse_members(list: &str) -> Result<Vec<Member>, Box<dyn Error>> {
    list.split(',')
        .map(|pair| {
            let (id, addr) = pair.split_once('=').ok_or("expected ID=ADDR")?;
            Ok(Member {
                id: id.parse()?,
                addr: addr.to_string(),
            })
        })
        .collect()
}

async fn kv_put(addr: &str, key: &str, value: &str) -> Result<(), Box<dyn Error>> {
    let request = PutRequest {
        client_id: u64::from(std::process::id()),
        op_id: 1,
        key: key.into(),
        value: value.into(),
    };
    let response = cluster_client(addr)?.put(request).await?.into_inner();
    if !response.ok {
        return Err(format!("not the leader; leader is node {}", response.leader_hint).into());
    }
    println!("ok");
    Ok(())
}

async fn kv_get(addr: &str, key: &str) -> Result<(), Box<dyn Error>> {
    let request = GetRequest {
        client_id: u64::from(std::process::id()),
        op_id: 1,
        key: key.into(),
    };
    let response = cluster_client(addr)?.get(request).await?.into_inner();
    if !response.ok {
        return Err(format!("not the leader; leader is node {}", response.leader_hint).into());
    }
    if response.found {
        println!("{}", String::from_utf8_lossy(&response.value));
    } else {
        println!("(not found)");
    }
    Ok(())
}

async fn change_members(addr: &str, members: &str) -> Result<(), Box<dyn Error>> {
    let request = MembershipRequest {
        voters: parse_members(members)?,
    };
    let response = cluster_client(addr)?
        .change_membership(request)
        .await?
        .into_inner();
    if !response.ok {
        return Err(format!(
            "membership change refused; leader is node {}",
            response.leader_hint
        )
        .into());
    }
    println!("ok");
    Ok(())
}

fn checked(reply: Reply) -> Result<Reply, Box<dyn Error>> {
    if !reply.ok {
        return Err(format!("not the leader; leader is node {}", reply.leader_hint).into());
    }
    if !reply.error.is_empty() {
        return Err(reply.error.into());
    }
    Ok(reply)
}

async fn create_topic(
    addr: &str,
    name: &str,
    partitions: &str,
    compact: bool,
) -> Result<(), Box<dyn Error>> {
    let request = CreateTopic {
        name: name.to_string(),
        partitions: partitions.parse()?,
        compact,
    };
    checked(
        broker_client(addr)?
            .create_topic(request)
            .await?
            .into_inner(),
    )?;
    println!("ok");
    Ok(())
}

async fn produce(addr: &str, topic: &str, key: &str, value: &str) -> Result<(), Box<dyn Error>> {
    let request = Produce {
        topic: topic.to_string(),
        partition: None,
        key: key.into(),
        values: vec![value.into()],
    };
    let reply = checked(broker_client(addr)?.produce(request).await?.into_inner())?;
    println!("{} {}", reply.partition, reply.offset);
    Ok(())
}

async fn consume(addr: &str, group: &str, topic: &str) -> Result<(), Box<dyn Error>> {
    let mut client = broker_client(addr)?;
    let member = format!("strata-{}", std::process::id());
    let join = JoinGroup {
        group: group.to_string(),
        member: member.clone(),
        topics: vec![topic.to_string()],
        session_timeout_ms: 10_000,
    };
    let joined = checked(client.join_group(join).await?.into_inner())?;
    for partition in joined.assignment.iter().map(|a| a.partition) {
        let committed = FetchOffset {
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
        };
        let mut offset = checked(client.fetch_offset(committed).await?.into_inner())?.offset;
        loop {
            let fetch = Fetch {
                topic: topic.to_string(),
                partition,
                offset,
                max: 100,
            };
            let records = checked(client.fetch(fetch).await?.into_inner())?.records;
            let Some(last) = records.last() else {
                break;
            };
            offset = last.offset + 1;
            for record in &records {
                let key = String::from_utf8_lossy(&record.key);
                let value = String::from_utf8_lossy(&record.value);
                println!("{partition} {} {key} {value}", record.offset);
            }
        }
        let commit = CommitOffset {
            group: group.to_string(),
            generation: joined.generation,
            member: member.clone(),
            topic: topic.to_string(),
            partition,
            offset,
        };
        checked(client.commit_offset(commit).await?.into_inner())?;
    }
    let leave = LeaveGroup {
        group: group.to_string(),
        member,
    };
    checked(client.leave_group(leave).await?.into_inner())?;
    Ok(())
}
