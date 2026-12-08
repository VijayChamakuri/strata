#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use prost::Message;
use strata_proto::v1::command::Op;
use strata_proto::v1::{Command, KvPair, KvSnapshot, Session};

#[derive(Default)]
pub struct Kv {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    sessions: BTreeMap<u64, u64>,
}

impl Kv {
    pub fn get(&self, key: &[u8]) -> Option<&Vec<u8>> {
        self.data.get(key)
    }

    pub fn snapshot(&self) -> Vec<u8> {
        KvSnapshot {
            pairs: self
                .data
                .iter()
                .map(|(key, value)| KvPair {
                    key: key.clone(),
                    value: value.clone(),
                })
                .collect(),
            sessions: self
                .sessions
                .iter()
                .map(|(&client_id, &op_id)| Session { client_id, op_id })
                .collect(),
        }
        .encode_to_vec()
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, prost::DecodeError> {
        let snapshot = KvSnapshot::decode(bytes)?;
        Ok(Self {
            data: snapshot
                .pairs
                .into_iter()
                .map(|pair| (pair.key, pair.value))
                .collect(),
            sessions: snapshot
                .sessions
                .into_iter()
                .map(|session| (session.client_id, session.op_id))
                .collect(),
        })
    }

    pub fn apply(&mut self, bytes: &[u8]) -> Result<(), prost::DecodeError> {
        let command = Command::decode(bytes)?;
        let Some(Op::Put(put)) = command.op else {
            return Ok(());
        };
        if self
            .sessions
            .get(&command.client_id)
            .is_some_and(|&last| command.op_id <= last)
        {
            return Ok(());
        }
        self.data.insert(put.key, put.value);
        self.sessions.insert(command.client_id, command.op_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use strata_proto::v1::Put;

    use super::*;

    fn put(client_id: u64, op_id: u64, key: &str, value: &str) -> Vec<u8> {
        Command {
            client_id,
            op_id,
            op: Some(Op::Put(Put {
                key: key.into(),
                value: value.into(),
            })),
            now_ms: 0,
        }
        .encode_to_vec()
    }

    fn value(kv: &Kv, key: &str) -> Option<String> {
        kv.get(key.as_bytes())
            .map(|v| String::from_utf8(v.clone()).unwrap())
    }

    #[test]
    fn apply_is_deterministic() {
        let entries = [
            put(1, 1, "a", "x"),
            Vec::new(),
            put(2, 1, "b", "y"),
            put(2, 2, "a", "z"),
        ];
        let run = || {
            let mut kv = Kv::default();
            for entry in &entries {
                kv.apply(entry).unwrap();
            }
            kv
        };
        let kv = run();
        assert_eq!(kv.snapshot(), run().snapshot());
        assert_eq!(value(&kv, "a").as_deref(), Some("z"));
        assert_eq!(value(&kv, "b").as_deref(), Some("y"));
        assert_eq!(value(&kv, "c"), None);
    }

    #[test]
    fn duplicate_op_applies_once() {
        let mut kv = Kv::default();
        kv.apply(&put(1, 1, "a", "x")).unwrap();
        kv.apply(&put(2, 1, "a", "y")).unwrap();
        kv.apply(&put(1, 1, "a", "x")).unwrap();
        assert_eq!(value(&kv, "a").as_deref(), Some("y"));
        kv.apply(&put(2, 2, "a", "z")).unwrap();
        kv.apply(&put(2, 1, "a", "old")).unwrap();
        assert_eq!(value(&kv, "a").as_deref(), Some("z"));
    }

    #[test]
    fn snapshot_then_restore_gives_identical_state_and_dedup() {
        let mut kv = Kv::default();
        kv.apply(&put(1, 1, "a", "x")).unwrap();
        kv.apply(&put(2, 4, "b", "y")).unwrap();
        let bytes = kv.snapshot();
        let mut restored = Kv::restore(&bytes).unwrap();
        assert_eq!(restored.snapshot(), bytes);
        for entry in [
            put(1, 1, "a", "dup"),
            put(2, 3, "b", "old"),
            put(3, 1, "c", "new"),
        ] {
            restored.apply(&entry).unwrap();
            kv.apply(&entry).unwrap();
        }
        assert_eq!(restored.snapshot(), kv.snapshot());
        assert_eq!(value(&restored, "a").as_deref(), Some("x"));
        assert_eq!(value(&restored, "c").as_deref(), Some("new"));
        assert_eq!(
            Kv::restore(&Kv::default().snapshot()).unwrap().snapshot(),
            Kv::default().snapshot()
        );
    }
}
