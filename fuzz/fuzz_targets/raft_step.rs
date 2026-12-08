#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use prost::Message;
use strata_proto::v1::{Member, RaftMessage};
use strata_raft::{Input, Raft, RaftConfig};
use strata_sim::SimDisk;

fuzz_target!(|data: &[u8]| {
    let voters = (1..=3).map(|id| Member { id, addr: String::new() }).collect();
    let mut raft = Raft::open(1, voters, SimDisk::default(), RaftConfig::default()).unwrap();
    let mut now = 0;
    let mut rest = data;
    while let [op, from, len, tail @ ..] = rest {
        let (body, next) = tail.split_at((*len as usize).min(tail.len()));
        rest = next;
        let input = match op % 4 {
            0 => {
                now += 50;
                Input::Tick
            }
            1 => Input::Propose(vec![body.to_vec()]),
            2 => Input::Read(u64::from(*from)),
            _ => match RaftMessage::decode(body) {
                Ok(message) => Input::Message {
                    from: u64::from(*from % 5),
                    message,
                },
                Err(_) => continue,
            },
        };
        if raft.step(now, input).is_err() {
            return;
        }
    }
});
