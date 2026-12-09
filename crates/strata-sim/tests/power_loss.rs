use strata_sim::{DiskFaults, run_power_loss, run_power_loss_with_faults};

#[test]
fn power_loss_run_is_deterministic() {
    assert_eq!(run_power_loss(42), run_power_loss(42));
}

#[test]
fn two_hundred_power_loss_seeds_lose_no_acknowledged_writes() {
    let mut acked = 0;
    let mut losses = 0;
    let mut full = 0;
    for seed in 0..200 {
        let report = run_power_loss(seed);
        assert_eq!(report.violation, None, "seed {seed}");
        assert_eq!(report.acknowledged_writes_lost, 0, "seed {seed}");
        assert_eq!(report.recovery_errors, 0, "seed {seed}");
        acked += report.acknowledged_writes;
        losses += report.power_losses;
        full += report.full_cluster_power_losses;
    }
    assert!(acked > 0);
    assert!(losses >= 400);
    assert_eq!(full, 200);
}

#[test]
fn lying_fsync_causes_violations_in_power_loss_harness() {
    let faults = DiskFaults {
        torn_writes: true,
        fsync_lie_per_mille: 500,
    };
    let caught = (0..100).any(|seed| {
        let report = run_power_loss_with_faults(seed, faults);
        report.violation.is_some() || report.acknowledged_writes_lost > 0
    });
    assert!(caught);
}
