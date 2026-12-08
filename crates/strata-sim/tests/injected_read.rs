use strata_sim::{Profile, SimConfig, Simulation};

#[test]
fn injected_read_without_quorum_is_found_as_a_stale_read_within_500_seeds() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Faults,
    };
    let found = (0..500).find_map(|seed| Simulation::new(seed, config).run().violation);
    let message = found.expect("the injected stale read must be found within 500 seeds");
    assert!(message.contains("linearizability"), "{message}");
    println!("injected bug found: {message}");
}
