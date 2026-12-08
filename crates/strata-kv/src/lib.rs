use std::collections::BTreeMap;

use prost::Message;
use strata_proto::v1::command::Op;
use strata_proto::v1::{Command, CommandResult};

#[derive(Debug, Default)]
pub struct Kv {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    sessions: BTreeMap<u64, (u64, CommandResult)>,
}

impl Kv {
    pub fn apply(&mut self, bytes: &[u8]) -> Result<CommandResult, prost::DecodeError> {
        let command = Command::decode(bytes)?;
        let Some(op) = command.op else {
            return Ok(CommandResult::default());
        };
        if let Some((last, result)) = self.sessions.get(&command.client_id)
            && command.op_id <= *last
        {
            return Ok(result.clone());
        }
        let result = match op {
            Op::Put(put) => {
                self.data.insert(put.key, put.value);
                CommandResult::default()
            }
            Op::Get(get) => self
                .data
                .get(&get.key)
                .map_or_else(CommandResult::default, |value| CommandResult {
                    found: true,
                    value: value.clone(),
                }),
        };
        self.sessions
            .insert(command.client_id, (command.op_id, result.clone()));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use strata_proto::v1::{Get, Put};

    use super::*;

    fn put(client_id: u64, op_id: u64, key: &str, value: &str) -> Vec<u8> {
        Command {
            client_id,
            op_id,
            op: Some(Op::Put(Put {
                key: key.into(),
                value: value.into(),
            })),
        }
        .encode_to_vec()
    }

    fn get(client_id: u64, op_id: u64, key: &str) -> Vec<u8> {
        Command {
            client_id,
            op_id,
            op: Some(Op::Get(Get { key: key.into() })),
        }
        .encode_to_vec()
    }

    fn found(value: &str) -> CommandResult {
        CommandResult {
            found: true,
            value: value.into(),
        }
    }

    #[test]
    fn apply_is_deterministic() {
        let entries = [
            put(1, 1, "a", "x"),
            get(2, 1, "a"),
            Vec::new(),
            put(2, 2, "a", "y"),
            get(1, 2, "a"),
            get(1, 3, "b"),
        ];
        let run = || {
            let mut kv = Kv::default();
            entries
                .iter()
                .map(|entry| kv.apply(entry).unwrap())
                .collect::<Vec<_>>()
        };
        let results = run();
        assert_eq!(results, run());
        assert_eq!(results[1], found("x"));
        assert_eq!(results[4], found("y"));
        assert_eq!(results[5], CommandResult::default());
    }

    #[test]
    fn duplicate_op_applies_once() {
        let mut kv = Kv::default();
        kv.apply(&put(1, 1, "a", "x")).unwrap();
        kv.apply(&put(2, 1, "a", "y")).unwrap();
        kv.apply(&put(1, 1, "a", "x")).unwrap();
        assert_eq!(kv.apply(&get(3, 1, "a")).unwrap(), found("y"));
        assert_eq!(kv.apply(&get(3, 1, "a")).unwrap(), found("y"));
        kv.apply(&put(2, 2, "a", "z")).unwrap();
        assert_eq!(kv.apply(&get(3, 1, "a")).unwrap(), found("y"));
    }
}
