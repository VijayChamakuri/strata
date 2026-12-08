use strata_sim::{Profile, SimConfig, Simulation};

const PROFILES: [Profile; 3] = [Profile::Delay, Profile::Faults, Profile::FsyncLies];

fn config(profile: Profile) -> SimConfig {
    SimConfig {
        millis: 5000,
        profile,
    }
}

fn trace(seed: u64, profile: Profile) -> Vec<u8> {
    Simulation::new(seed, config(profile)).run().trace
}

#[test]
fn same_seed_gives_byte_identical_trace_in_every_profile() {
    for profile in PROFILES {
        let first = trace(7, profile);
        assert!(!first.is_empty());
        assert_eq!(first, trace(7, profile), "{}", profile.name());
    }
}

#[test]
fn different_seeds_give_different_traces() {
    for profile in PROFILES {
        assert_ne!(trace(1, profile), trace(2, profile), "{}", profile.name());
    }
}

#[test]
fn profile_names_round_trip() {
    for profile in PROFILES {
        assert_eq!(profile.name().parse(), Ok(profile));
    }
    assert!("chaos".parse::<Profile>().is_err());
}

#[test]
fn two_hundred_fault_seeds_have_no_violations() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Faults,
    };
    for seed in 0..200 {
        let report = Simulation::new(seed, config).run();
        assert_eq!(report.violation, None);
        assert!(report.stats.completed > 0);
    }
}
