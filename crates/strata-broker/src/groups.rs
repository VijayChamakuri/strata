use std::collections::{BTreeMap, BTreeSet};

use strata_proto::v1::{CommittedOffset, GroupState, MemberState, TopicPartition};

#[derive(Default)]
pub(crate) struct Group {
    pub(crate) generation: u64,
    members: BTreeMap<String, Member>,
    pub(crate) offsets: BTreeMap<(String, u32), u64>,
}

struct Member {
    topics: BTreeSet<String>,
    session_timeout_ms: u64,
    last_seen_ms: u64,
}

impl Group {
    pub(crate) fn join(&mut self, id: String, topics: Vec<String>, timeout: u64, now: u64) {
        let topics: BTreeSet<String> = topics.into_iter().collect();
        if self.members.get(&id).is_none_or(|m| m.topics != topics) {
            self.generation += 1;
        }
        let member = Member {
            topics,
            session_timeout_ms: timeout,
            last_seen_ms: now,
        };
        self.members.insert(id, member);
    }

    pub(crate) fn heartbeat(&mut self, id: &str, now: u64) -> bool {
        let member = self.members.get_mut(id);
        member.map(|m| m.last_seen_ms = now).is_some()
    }

    pub(crate) fn leave(&mut self, id: &str) -> bool {
        let left = self.members.remove(id).is_some();
        self.generation += u64::from(left);
        left
    }

    pub(crate) fn expire(&mut self, now: u64) {
        let before = self.members.len();
        self.members
            .retain(|_, m| m.last_seen_ms + m.session_timeout_ms >= now);
        self.generation += u64::from(self.members.len() < before);
    }

    pub(crate) fn assignment(
        &self,
        id: &str,
        partitions: &dyn Fn(&str) -> u32,
    ) -> Vec<TopicPartition> {
        let Some(member) = self.members.get(id) else {
            return Vec::new();
        };
        let mut assigned = Vec::new();
        for topic in &member.topics {
            let subscribers: Vec<&String> = self
                .members
                .iter()
                .filter(|(_, m)| m.topics.contains(topic))
                .map(|(id, _)| id)
                .collect();
            let rank = subscribers.iter().take_while(|s| s.as_str() < id).count() as u32;
            let members = subscribers.len() as u32;
            let count = partitions(topic);
            let start = rank * (count / members) + rank.min(count % members);
            let len = count / members + u32::from(rank < count % members);
            assigned.extend((start..start + len).map(|partition| TopicPartition {
                topic: topic.clone(),
                partition,
            }));
        }
        assigned
    }

    pub(crate) fn state(&self, name: &str) -> GroupState {
        GroupState {
            name: name.to_string(),
            generation: self.generation,
            members: self
                .members
                .iter()
                .map(|(id, m)| MemberState {
                    id: id.clone(),
                    topics: m.topics.iter().cloned().collect(),
                    session_timeout_ms: m.session_timeout_ms,
                    last_seen_ms: m.last_seen_ms,
                })
                .collect(),
            offsets: self
                .offsets
                .iter()
                .map(|((topic, partition), &offset)| CommittedOffset {
                    topic: topic.clone(),
                    partition: *partition,
                    offset,
                })
                .collect(),
        }
    }

    pub(crate) fn restore(state: GroupState) -> (String, Self) {
        let group = Self {
            generation: state.generation,
            members: state
                .members
                .into_iter()
                .map(|m| {
                    let member = Member {
                        topics: m.topics.into_iter().collect(),
                        session_timeout_ms: m.session_timeout_ms,
                        last_seen_ms: m.last_seen_ms,
                    };
                    (m.id, member)
                })
                .collect(),
            offsets: state
                .offsets
                .into_iter()
                .map(|o| ((o.topic, o.partition), o.offset))
                .collect(),
        };
        (state.name, group)
    }
}
