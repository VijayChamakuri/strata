use strata_sim::{Profile, SimConfig, Simulation};

#[test]
fn injected_read_without_quorum_is_caught_as_a_stale_read_in_a_tenth_of_500_seeds() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Faults,
    };
    let found: Vec<String> = (0..500)
        .filter_map(|seed| Simulation::new(seed, config).run().violation)
        .collect();
    assert!(found.len() >= 50, "caught in only {} seeds", found.len());
    assert!(
        found.iter().all(|m| m.contains("linearizability")),
        "{found:?}"
    );
    println!("injected bug caught in {} of 500 seeds", found.len());
}
