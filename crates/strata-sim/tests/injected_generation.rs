use strata_sim::{Profile, SimConfig, Simulation};

#[test]
fn injected_commit_from_a_stale_generation_is_found_within_500_seeds() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Topics,
    };
    let found = (0..500).find_map(|seed| Simulation::new(seed, config).run().violation);
    let message = found.expect("the injected bug must be found within 500 seeds");
    println!("injected bug found: {message}");
}
