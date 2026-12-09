#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};

#[derive(Debug, PartialEq, Eq)]
pub enum Kind {
    Put(Vec<u8>),
    Get(Option<Vec<u8>>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Operation {
    pub client: u64,
    pub call: u64,
    pub ret: Option<u64>,
    pub key: Vec<u8>,
    pub kind: Kind,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Violation { key: Vec<u8> },
    Unknown { key: Vec<u8> },
}

pub fn check(history: &[Operation], step_budget: u64) -> Outcome {
    let mut by_key: BTreeMap<&[u8], Vec<&Operation>> = BTreeMap::new();
    for op in history {
        if op.ret.is_some() || matches!(op.kind, Kind::Put(_)) {
            by_key.entry(&op.key).or_default().push(op);
        }
    }
    let mut unknown = None;
    for (key, ops) in by_key {
        match check_key(&ops, step_budget) {
            Some(true) => {}
            Some(false) => return Outcome::Violation { key: key.to_vec() },
            None => {
                unknown.get_or_insert(key.to_vec());
            }
        }
    }
    unknown.map_or(Outcome::Ok, |key| Outcome::Unknown { key })
}

fn unlink(next: &mut [usize], prev: &mut [usize], x: usize) {
    next[prev[x]] = next[x];
    prev[next[x]] = prev[x];
}

fn relink(next: &mut [usize], prev: &mut [usize], x: usize) {
    next[prev[x]] = x;
    prev[next[x]] = x;
}

#[cfg(test)]
mod tests;

fn check_key(ops: &[&Operation], step_budget: u64) -> Option<bool> {
    let mut events = Vec::new();
    for (i, op) in ops.iter().enumerate() {
        events.push((op.call, false, i));
        if let Some(ret) = op.ret {
            events.push((ret, true, i));
        }
    }
    events.sort_unstable();
    let head = events.len();
    let mut next: Vec<usize> = (0..=head).map(|i| (i + 1) % (head + 1)).collect();
    let mut prev: Vec<usize> = (0..=head).map(|i| (i + head) % (head + 1)).collect();
    let mut call_at = vec![0; ops.len()];
    let mut ret_at = vec![None; ops.len()];
    for (position, &(_, is_return, op)) in events.iter().enumerate() {
        if is_return {
            ret_at[op] = Some(position);
        } else {
            call_at[op] = position;
        }
    }

    let mut state: Option<&[u8]> = None;
    let mut linearized = vec![0u64; ops.len().div_ceil(64)];
    let mut seen = HashSet::new();
    let mut stack: Vec<(usize, Option<&[u8]>)> = Vec::new();
    let mut cursor = next[head];
    let mut steps = 0;
    while cursor != head {
        steps += 1;
        if steps > step_budget {
            return None;
        }
        let (_, is_return, op) = events[cursor];
        if is_return {
            let Some((op, previous)) = stack.pop() else {
                return Some(false);
            };
            linearized[op / 64] &= !(1 << (op % 64));
            state = previous;
            if let Some(ret) = ret_at[op] {
                relink(&mut next, &mut prev, ret);
            }
            relink(&mut next, &mut prev, call_at[op]);
            cursor = next[call_at[op]];
            continue;
        }
        let after = match &ops[op].kind {
            Kind::Put(value) => Some(Some(value.as_slice())),
            Kind::Get(value) => (value.as_deref() == state).then_some(state),
        };
        if let Some(after) = after {
            linearized[op / 64] |= 1 << (op % 64);
            if seen.insert((linearized.clone(), after)) {
                stack.push((op, state));
                state = after;
                unlink(&mut next, &mut prev, call_at[op]);
                if let Some(ret) = ret_at[op] {
                    unlink(&mut next, &mut prev, ret);
                }
                cursor = next[head];
                continue;
            }
            linearized[op / 64] &= !(1 << (op % 64));
        }
        cursor = next[cursor];
    }
    Some(true)
}
