use strata_sim::{Profile, SimConfig, Simulation};

const PROFILES: [Profile; 5] = [
    Profile::Delay,
    Profile::Faults,
    Profile::FsyncLies,
    Profile::Membership,
    Profile::Topics,
];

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

fn two_hundred_seeds_have_no_violations(profile: Profile) {
    let config = SimConfig {
        millis: 10_000,
        profile,
    };
    for seed in 0..200 {
        let report = Simulation::new(seed, config).run();
        assert_eq!(report.violation, None);
        assert!(report.stats.completed > 0);
    }
}

#[test]
fn two_hundred_fault_seeds_have_no_violations() {
    two_hundred_seeds_have_no_violations(Profile::Faults);
}

#[test]
fn two_hundred_membership_seeds_have_no_violations() {
    two_hundred_seeds_have_no_violations(Profile::Membership);
}

#[test]
fn two_hundred_topics_seeds_have_no_violations() {
    two_hundred_seeds_have_no_violations(Profile::Topics);
}

#[test]
fn history_uses_strictly_increasing_event_sequence_stamps() {
    let report = Simulation::new(3, config(Profile::Faults)).run();
    let mut stamps: Vec<u64> = report
        .history
        .iter()
        .flat_map(|op| std::iter::once(op.call).chain(op.ret))
        .collect();
    assert!(
        report
            .history
            .iter()
            .all(|op| op.ret.is_none_or(|ret| ret > op.call))
    );
    let count = stamps.len();
    stamps.sort_unstable();
    stamps.dedup();
    assert_eq!(stamps.len(), count);
}

#[test]
fn client_retries_are_deduplicated_by_the_kv() {
    let config = SimConfig {
        millis: 10_000,
        profile: Profile::Faults,
    };
    let suppressed: u64 = (0..50)
        .map(|seed| {
            let report = Simulation::new(seed, config).run();
            assert_eq!(report.violation, None);
            report.stats.duplicates_suppressed
        })
        .sum();
    assert!(suppressed > 0);
}
