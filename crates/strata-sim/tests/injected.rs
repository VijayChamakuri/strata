use strata_sim::{Profile, SimConfig, Simulation};

#[test]
fn injected_commit_without_majority_is_found_within_200_seeds() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Faults,
    };
    let found = (0..200).find_map(|seed| Simulation::new(seed, config).run().violation);
    let message = found.expect("the injected bug must be found within 200 seeds");
    println!("injected bug found: {message}");
}
