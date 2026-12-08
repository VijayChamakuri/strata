use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngSeed};
use strata_check::{Kind, Operation, Outcome, check};

fn config() -> Config {
    Config {
        cases: 2000,
        rng_seed: RngSeed::Fixed(11),
        failure_persistence: None,
        ..Config::default()
    }
}

fn history(ops: Vec<(u8, bool, Option<u8>)>, order: Vec<usize>) -> Vec<Operation> {
    ops.into_iter()
        .enumerate()
        .map(|(i, (value, is_put, read))| {
            let (a, b) = (order[2 * i] as u64, order[2 * i + 1] as u64);
            let (call, ret) = (a.min(b), a.max(b));
            let kind = if is_put {
                Kind::Put(vec![value])
            } else {
                Kind::Get(read.map(|r| vec![r]))
            };
            let indeterminate = is_put && value == 0;
            Operation {
                client: i as u64,
                call,
                ret: (!indeterminate).then_some(ret),
                key: b"k".to_vec(),
                kind,
            }
        })
        .collect()
}

fn legal(order: &[&Operation]) -> bool {
    let mut state: Option<&[u8]> = None;
    for (i, op) in order.iter().enumerate() {
        if order[i + 1..]
            .iter()
            .any(|later| later.ret.is_some_and(|ret| ret < op.call))
        {
            return false;
        }
        match &op.kind {
            Kind::Put(value) => state = Some(value),
            Kind::Get(read) if read.as_deref() == state => {}
            Kind::Get(_) => return false,
        }
    }
    true
}

fn permutations(chosen: &mut Vec<&Operation>, k: usize) -> bool {
    if k == chosen.len() {
        return legal(chosen);
    }
    for i in k..chosen.len() {
        chosen.swap(k, i);
        if permutations(chosen, k + 1) {
            return true;
        }
        chosen.swap(k, i);
    }
    false
}

fn brute_force(history: &[Operation]) -> bool {
    let ops: Vec<&Operation> = history
        .iter()
        .filter(|op| op.ret.is_some() || matches!(op.kind, Kind::Put(_)))
        .collect();
    let optional: Vec<usize> = (0..ops.len()).filter(|&i| ops[i].ret.is_none()).collect();
    (0..1u32 << optional.len()).any(|mask| {
        let included = |i: &usize| {
            let bit = optional.iter().position(|o| o == i);
            bit.is_none_or(|bit| mask >> bit & 1 == 1)
        };
        let mut chosen: Vec<&Operation> = (0..ops.len()).filter(included).map(|i| ops[i]).collect();
        permutations(&mut chosen, 0)
    })
}

fn histories() -> impl Strategy<Value = Vec<Operation>> {
    vec((0u8..3, any::<bool>(), proptest::option::of(1u8..3)), 1..7).prop_flat_map(|ops| {
        let times = Just((0..2 * ops.len()).collect::<Vec<_>>()).prop_shuffle();
        (Just(ops), times).prop_map(|(ops, times)| history(ops, times))
    })
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn checker_agrees_with_a_brute_force_search(history in histories()) {
        let expected = if brute_force(&history) {
            Outcome::Ok
        } else {
            Outcome::Violation { key: b"k".to_vec() }
        };
        prop_assert_eq!(check(&history, 10_000_000), expected);
    }
}
