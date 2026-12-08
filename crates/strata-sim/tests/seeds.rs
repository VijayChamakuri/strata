use strata_sim::{Profile, SimConfig, Simulation};

#[test]
fn joining_node_snapshots_record_the_bootstrap_config() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Membership,
    };
    for seed in [
        13011, 17131, 17391, 17579, 32643, 34887, 40308, 43306, 45523,
    ] {
        assert_eq!(
            Simulation::new(seed, config).run().violation,
            None,
            "seed {seed}"
        );
    }
}
