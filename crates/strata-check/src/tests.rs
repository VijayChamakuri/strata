use super::*;

const BUDGET: u64 = 1_000_000;

fn put(client: u64, call: u64, ret: Option<u64>, value: &str) -> Operation {
    Operation {
        client,
        call,
        ret,
        key: b"k".to_vec(),
        kind: Kind::Put(value.as_bytes().to_vec()),
    }
}

fn get(client: u64, call: u64, ret: u64, value: Option<&str>) -> Operation {
    Operation {
        client,
        call,
        ret: Some(ret),
        key: b"k".to_vec(),
        kind: Kind::Get(value.map(|v| v.as_bytes().to_vec())),
    }
}

fn violation() -> Outcome {
    Outcome::Violation { key: b"k".to_vec() }
}

#[test]
fn concurrent_history_is_linearizable() {
    let history = [
        get(1, 0, 2, None),
        put(2, 1, Some(10), "a"),
        get(3, 5, 6, Some("a")),
        put(1, 7, Some(12), "b"),
        get(3, 8, 9, Some("a")),
        get(2, 11, 13, Some("b")),
    ];
    assert_eq!(check(&history, BUDGET), Outcome::Ok);
}

#[test]
fn stale_read_is_not_linearizable() {
    let history = [
        put(1, 0, Some(1), "a"),
        put(1, 2, Some(3), "b"),
        get(2, 4, 5, Some("a")),
    ];
    assert_eq!(check(&history, BUDGET), violation());
}

#[test]
fn lost_acknowledged_write_is_not_linearizable() {
    let history = [put(1, 0, Some(1), "a"), get(2, 2, 3, None)];
    assert_eq!(check(&history, BUDGET), violation());
}

#[test]
fn indeterminate_write_is_linearizable_only_if_it_took_effect() {
    let history = [
        put(1, 0, None, "a"),
        get(2, 5, 6, None),
        get(2, 7, 8, Some("a")),
    ];
    assert_eq!(check(&history, BUDGET), Outcome::Ok);
    assert_eq!(check(&history[1..], BUDGET), violation());
    let reversed = [
        put(1, 0, None, "a"),
        get(2, 5, 6, Some("a")),
        get(2, 7, 8, None),
    ];
    assert_eq!(check(&reversed, BUDGET), violation());
}

#[test]
fn indeterminate_read_is_ignored() {
    let mut history = vec![put(1, 0, Some(1), "a")];
    history.push(Operation {
        ret: None,
        ..get(2, 2, 0, Some("never"))
    });
    assert_eq!(check(&history, BUDGET), Outcome::Ok);
}

#[test]
fn keys_are_checked_independently() {
    let other = Operation {
        key: b"other".to_vec(),
        ..get(2, 2, 3, None)
    };
    assert_eq!(
        check(&[put(1, 0, Some(1), "a"), other], BUDGET),
        Outcome::Ok
    );
}

#[test]
fn exhausted_budget_is_unknown() {
    let history: Vec<_> = (0..12)
        .map(|i| put(i, 0, Some(100), &i.to_string()))
        .chain([get(99, 101, 102, Some("0"))])
        .collect();
    assert_eq!(check(&history, BUDGET), Outcome::Ok);
    assert_eq!(check(&history, 10), Outcome::Unknown { key: b"k".to_vec() });
}
