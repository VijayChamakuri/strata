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

#[test]
fn torn_group_commit_batches_recover_as_torn_tails() {
    let runs = [
        (Profile::Faults, [87, 96, 167, 217, 245]),
        (Profile::Membership, [27, 49, 106, 162, 227]),
    ];
    for (profile, seeds) in runs {
        let config = SimConfig {
            millis: 10_000,
            profile,
        };
        for seed in seeds {
            assert_eq!(
                Simulation::new(seed, config).run().violation,
                None,
                "seed {seed}"
            );
        }
    }
}

#[test]
fn reopened_partition_logs_sync_what_the_old_handle_left_unsynced() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Topics,
    };
    for seed in [2, 8, 11, 15, 16] {
        assert_eq!(
            Simulation::new(seed, config).run().violation,
            None,
            "seed {seed}"
        );
    }
}

#[test]
fn a_voter_restarted_from_an_older_snapshot_still_campaigns() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Membership,
    };
    assert_eq!(Simulation::new(8622, config).run().violation, None);
}
