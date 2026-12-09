use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};
use prost::Message;
use strata_broker::Machine;
use strata_log::visit_frames;
use strata_proto::v1::peer_client::PeerClient;
use strata_proto::v1::raft_message::Message as RaftMessageKind;
use strata_proto::v1::{
    AppendEntries, InstallSnapshot, MachineSnapshot, PeerMessage, RaftMessage, SnapshotChunk,
    SnapshotHeader, TopicRecord,
};
use tonic::transport::Channel;

use crate::FsDisk;
use crate::metrics::Metrics;

const CHUNK_BYTES: usize = 256 * 1024;

pub(crate) fn probe_message(snapshot: &InstallSnapshot) -> RaftMessage {
    RaftMessage {
        message: Some(RaftMessageKind::AppendEntries(AppendEntries {
            term: snapshot.term,
            leader_id: snapshot.leader_id,
            prev_log_index: snapshot.last_index,
            prev_log_term: snapshot.last_term,
            leader_commit: snapshot.last_index,
            read_round: snapshot.read_round,
            entries: Vec::new(),
        })),
    }
}

pub(crate) async fn transfer(
    to: u64,
    mut client: PeerClient<Channel>,
    mut install: InstallSnapshot,
    files: Arc<SnapshotFiles>,
    metrics: Arc<Metrics>,
    wanted: Arc<AtomicBool>,
) {
    let metadata = std::mem::take(&mut install.data);
    let header = SnapshotHeader {
        to,
        snapshot: Some(install.clone()),
    };
    let probe = tokio::time::timeout(
        Duration::from_secs(1),
        client.probe_snapshot(header.clone()),
    )
    .await;
    let legacy = match probe {
        Ok(Ok(reply)) if reply.get_ref().needed => false,
        Ok(Err(status)) if status.code() == tonic::Code::Unimplemented => true,
        _ => return,
    };
    let measured = metrics.clone();
    let Ok(Ok(data)) = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let data = files.ship(&metadata)?;
        measured.observe_ship(start.elapsed(), data.len());
        Ok::<_, io::Error>(data)
    })
    .await
    else {
        return;
    };
    // Raft may have switched this peer to log entries while the snapshot was built.
    if !wanted.load(Ordering::Relaxed) {
        return;
    }
    metrics.snapshot_sends.inc();
    if legacy {
        let from = install.leader_id;
        install.data = data;
        let message = RaftMessage {
            message: Some(RaftMessageKind::InstallSnapshot(install)),
        }
        .encode_to_vec();
        let _ = client.send(PeerMessage { from, to, message }).await;
    } else {
        let first = SnapshotChunk {
            header: Some(header),
            size: data.len() as u64,
            data: Vec::new(),
        };
        let chunks = stream::unfold((data, 0), |(data, offset)| async move {
            if offset == data.len() {
                return None;
            }
            let end = (offset + CHUNK_BYTES).min(data.len());
            let chunk = SnapshotChunk {
                data: data[offset..end].to_vec(),
                ..Default::default()
            };
            Some((chunk, (data, end)))
        });
        let _ = client
            .transfer_snapshot(stream::iter([first]).chain(chunks))
            .await;
    }
}

#[derive(Default)]
pub(crate) struct SnapshotFiles {
    partitions: BTreeMap<(String, usize), Vec<(File, u64)>>,
}

impl SnapshotFiles {
    pub fn capture(machine: &Machine<FsDisk>) -> io::Result<Self> {
        let mut partitions = BTreeMap::new();
        for (name, i, log) in machine.partition_logs() {
            // The file handle survives compaction's rename, and the length excludes later appends.
            let files =
                log.pin_segments(|disk, name, len| Ok((disk.file(name)?.try_clone()?, len)))?;
            partitions.insert((name.to_owned(), i), files);
        }
        Ok(Self { partitions })
    }

    pub fn ship(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        let mut snapshot = MachineSnapshot::decode(data)?;
        if snapshot.includes_partition_records {
            return Ok(data.to_vec());
        }
        snapshot.includes_partition_records = true;
        for topic in &mut snapshot.topics {
            for (i, partition) in topic.partitions.iter_mut().enumerate() {
                partition.records.clear();
                let segments = self
                    .partitions
                    .get(&(topic.name.clone(), i))
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "missing snapshot partition")
                    })?;
                for (file, len) in segments {
                    let mut data = vec![0; usize::try_from(*len).map_err(io::Error::other)?];
                    file.read_exact_at(&mut data, 0)?;
                    visit_frames(&data, |offset, payload| {
                        if offset < partition.next_offset {
                            partition.records.push(TopicRecord {
                                offset,
                                ..TopicRecord::decode(payload)?
                            });
                        }
                        Ok(())
                    })?;
                }
            }
        }
        Ok(snapshot.encode_to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_broker::BrokerConfig;
    use strata_log::LogConfig;
    use strata_proto::v1::command::Op;
    use strata_proto::v1::{Command, CreateTopic, Fetch, Produce};

    #[test]
    fn pinned_segments_preserve_snapshot_offsets_and_compaction_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let config = BrokerConfig {
            log: LogConfig {
                segment_bytes: 32,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut machine = Machine::new(FsDisk::open(dir.path()).unwrap(), config);
        let apply = |machine: &mut Machine<FsDisk>, index, op| {
            let command = Command {
                op: Some(op),
                ..Default::default()
            };
            machine.apply(index, &command.encode_to_vec()).unwrap();
        };
        let fetch = Fetch {
            topic: "t".into(),
            max: 10,
            ..Default::default()
        };
        let produce = |key: u8, value: u8| {
            Op::Produce(Produce {
                topic: "t".into(),
                key: vec![key],
                values: vec![vec![value; 64]],
                ..Default::default()
            })
        };
        apply(
            &mut machine,
            1,
            Op::CreateTopic(CreateTopic {
                name: "t".into(),
                partitions: 1,
                compact: true,
            }),
        );
        apply(&mut machine, 2, produce(1, 1));
        apply(&mut machine, 3, produce(1, 2));
        apply(&mut machine, 4, produce(2, 3));
        let untrimmed = machine.ship(&machine.state()).unwrap();
        machine.compact(0).unwrap();
        let expected = machine.fetch(&fetch).unwrap().records;
        assert_eq!(
            expected.iter().map(|r| r.offset).collect::<Vec<_>>(),
            [1, 2]
        );
        let cut = machine.snapshot().unwrap();
        let files = SnapshotFiles::capture(&machine).unwrap();
        apply(&mut machine, 5, produce(1, 4));
        machine.compact(0).unwrap();
        let shipped = files.ship(&cut).unwrap();
        let other = tempfile::tempdir().unwrap();
        let mut follower = Machine::new(FsDisk::open(other.path()).unwrap(), config);
        follower.restore(&untrimmed).unwrap();
        follower.restore(&shipped).unwrap();
        assert_eq!(follower.fetch(&fetch).unwrap().records, expected);
        assert_eq!(follower.state(), cut);
    }
}
