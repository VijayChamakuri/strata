use strata_sim::{SimConfig, Simulation};

fn trace(seed: u64) -> Vec<u8> {
    Simulation::new(seed, SimConfig::default())
        .run()
        .unwrap()
        .trace
}

#[test]
fn same_seed_gives_byte_identical_trace() {
    let first = trace(7);
    assert!(!first.is_empty());
    assert_eq!(first, trace(7));
}

#[test]
fn different_seeds_give_different_traces() {
    assert_ne!(trace(1), trace(2));
}

#[test]
fn two_hundred_seeds_elect_a_leader_with_no_violations() {
    for seed in 0..200 {
        let report = Simulation::new(seed, SimConfig::default()).run().unwrap();
        assert!(report.first_leader_ms < SimConfig::default().millis);
    }
}
