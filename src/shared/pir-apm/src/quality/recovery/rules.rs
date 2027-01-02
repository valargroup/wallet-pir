use super::View;
use crate::quality::Policy;
use pir_apm::{
    incidents::Condition,
    recovery::{split, Stage},
};

pub(crate) fn conditions(
    view: &View,
    phase: &str,
    stage: &Stage,
    now: u64,
    p: &Policy,
) -> Vec<Condition> {
    let mut checks = Vec::new();
    let current = view.samples.get(phase).filter(|s| s.fresh(phase, now));
    let at = current.map_or(now, |s| s.at);
    let gauge = |k: &str| current.and_then(|s| s.gauge(k));
    let canonical = current.and_then(|s| s.canonical);
    let lag = gauge("lag");
    let describe = |v: Option<f64>| v.map_or_else(|| "unknown".to_owned(), |n| format!("{n:.0}"));
    let observed = format!(
        "height {}, lag {} blocks, canonical {}",
        describe(gauge("height")),
        describe(lag),
        canonical.map_or("unknown", |ok| if ok { "yes" } else { "no" })
    );
    let mut add = |name: &str,
                   level: &str,
                   firing: Option<bool>,
                   hold: u64,
                   sample: u64,
                   threshold: String| {
        checks.push(Condition {
            retired: !stage.enabled(),
            key: format!("recovery_{phase}_{name}"),
            resource: format!("Recovery {phase}"),
            severity: level.into(),
            firing,
            observed: observed.clone(),
            threshold,
            hold_seconds: hold,
            sample: if stage.enabled() { sample } else { now },
            window_seconds: 0,
        });
    };
    add(
        "canonical",
        "critical",
        canonical.map(|ok| !ok),
        0,
        at,
        "block must match the trusted node at the served height".into(),
    );
    add(
        "reference",
        "warning",
        gauge("height").map(|_| canonical.is_none()),
        60,
        at,
        "trusted block check unavailable for 60s".into(),
    );
    add(
        "state",
        "warning",
        Some(!view.known || now.saturating_sub(view.sampled_at) > 45),
        60,
        now,
        "deployment state must be readable".into(),
    );
    if phase.ends_with("-edge") {
        return checks;
    }
    // Public probe availability belongs exclusively to pir-monitor.
    add(
        "unavailable",
        "critical",
        Some(current.is_none()),
        60,
        now,
        "missing or stale private metrics for 60s".into(),
    );
    add(
        "head",
        "critical",
        current.map(|s| s.gauge("height").is_none()),
        60,
        at,
        "no approved head for 60s".into(),
    );
    if split(phase).1 == "publisher" {
        add(
            "capacity",
            "critical",
            gauge("capacity_exceeded").map(|v| v > 0.),
            0,
            at,
            "tree capacity exceeded".into(),
        );
    }
    add(
        "lag",
        "warning",
        lag.and_then(|n| {
            if n >= p.lag_warning_blocks {
                Some(true)
            } else {
                canonical.filter(|ok| *ok).map(|_| false)
            }
        }),
        p.lag_hold_seconds,
        at,
        format!(
            "at least {} blocks behind for {}s",
            p.lag_warning_blocks, p.lag_hold_seconds
        ),
    );
    for (level, budget) in [
        ("warning", p.last_success_warning_seconds),
        ("critical", p.last_success_critical_seconds),
    ] {
        let firing = lag.and_then(|behind| {
            if behind == 0. {
                canonical.filter(|ok| *ok).map(|_| false)
            } else {
                gauge("advanced_at")
                    .filter(|t| *t > 0. && *t <= now as f64)
                    .map(|t| now as f64 - t > budget)
            }
        });
        add(
            &format!("age_{level}"),
            level,
            firing,
            p.last_success_hold_seconds,
            at,
            format!(
                "no progress for {budget}s while behind for {}s",
                p.last_success_hold_seconds
            ),
        );
    }
    checks
}

#[cfg(test)]
mod tests {
    use super::super::Sample;
    use super::*;
    use pir_apm::incidents::Store;
    fn sample(at: u64, lag: f64) -> Sample {
        let mut s = Sample {
            at,
            canonical: Some(true),
            ..Default::default()
        };
        for (k, v) in [
            ("height", 102.),
            ("lag", lag),
            ("advanced_at", 10.),
            ("capacity_exceeded", 0.),
        ] {
            s.values.gauges.insert(k.into(), v);
        }
        s
    }
    fn stage() -> Stage {
        Stage {
            generation: "a".repeat(32),
            since: 1,
            ..Default::default()
        }
    }
    #[test]
    fn quiet_chain_missing_node_capacity_and_withdrawal_are_distinct() {
        let mut view = View {
            known: true,
            sampled_at: 2000,
            ..Default::default()
        };
        let decision = |v: &View, name: &str| {
            conditions(v, "publisher", &stage(), 2000, &Policy::default())
                .into_iter()
                .find(|c| c.key == format!("recovery_publisher_{name}"))
                .unwrap()
                .firing
        };
        assert_eq!(decision(&view, "unavailable"), Some(true));
        assert_eq!(decision(&view, "capacity"), None);
        view.samples.insert("publisher".into(), sample(2000, 0.));
        assert_eq!(decision(&view, "age_critical"), Some(false));
        let s = view.samples.get_mut("publisher").unwrap();
        s.values.gauges.insert("capacity_exceeded".into(), 1.);
        s.canonical = Some(false);
        assert_eq!(decision(&view, "capacity"), Some(true));
        assert_eq!(decision(&view, "canonical"), Some(true));
        let s = view.samples.get_mut("publisher").unwrap();
        s.canonical = None;
        s.values.gauges.remove("lag");
        assert_eq!(decision(&view, "age_critical"), None);
        assert_eq!(decision(&view, "canonical"), None);
        assert_eq!(decision(&view, "reference"), Some(true));
        view.samples
            .get_mut("publisher")
            .unwrap()
            .values
            .gauges
            .remove("height");
        assert_eq!(decision(&view, "head"), Some(true));
        assert!(conditions(
            &view,
            "publisher",
            &Stage::default(),
            2000,
            &Policy::default()
        )
        .iter()
        .all(|c| c.retired));
    }
    #[test]
    fn canonical_but_stuck_replica_fires_once_and_needs_distinct_recovery_samples() {
        let path = std::env::temp_dir().join(format!("lag-{}.sqlite", rand::random::<u64>()));
        let mut db = Store::open(&path).unwrap();
        let mut view = View {
            known: true,
            ..Default::default()
        };
        let mut run = |at: u64, lag: Option<f64>| {
            view.sampled_at = at;
            view.samples.clear();
            if let Some(n) = lag {
                view.samples.insert("query".into(), sample(at, n));
            }
            let checks = conditions(&view, "query", &stage(), at, &Policy::default());
            db.evaluate(&checks, at, false, "test", "https://example.invalid")
                .unwrap();
            (
                db.incidents()
                    .unwrap()
                    .into_iter()
                    .filter(|i| i.active)
                    .count(),
                db.health(true, at).unwrap().pending,
            )
        };
        for at in (1000..1120).step_by(15) {
            assert_eq!(run(at, Some(8.)), (0, 0));
        }
        for at in (1120..1300).step_by(15) {
            assert_eq!(run(at, Some(8.)), (2, 2));
        }
        assert_eq!(run(1300, Some(8.)), (3, 3));
        assert_eq!(run(1315, None), (3, 3));
        assert_eq!(run(1330, Some(0.)), (3, 3));
        assert_eq!(run(1345, Some(0.)), (0, 6));
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
