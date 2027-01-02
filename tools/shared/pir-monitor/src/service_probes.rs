//! Independent canaries for Status, Transparent history (v12), the receiver directory and
//! the one-query txid display. Separate native binaries avoid unifying Enhance and
//! Transparent PIR backends.
use anyhow::Result;
use pir_apm::incidents::{unix_time, Condition};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub service: String,
    pub command: Vec<String>,
    pub timeout_seconds: u64,
}
#[derive(Clone, Default, Serialize)]
pub struct Probe {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block: Option<(u32, String)>,
    #[serde(skip)]
    pub generation: String,
    pub sampled_at: u64,
    pub duration_seconds: f64,
    pub successes: u64,
    pub failures: u64,
    pub consecutive_failures: u64,
    pub consecutive_slow: u64,
    pub category: String,
    /// Of `duration_seconds`, the time the probe reported waiting for the service to
    /// catch up with a new publication before the run it reports. Not query latency.
    pub waited_seconds: f64,
}
impl Probe {
    /// Count one run. A successful run is slow when it took over 5 s beyond the wait
    /// it reported.
    fn record(&mut self, category: String, duration_seconds: f64, waited_seconds: f64, now: u64) {
        self.sampled_at = now;
        self.duration_seconds = duration_seconds;
        self.waited_seconds = waited_seconds.clamp(0., duration_seconds);
        if category.is_empty() {
            self.successes += 1;
            self.consecutive_failures = 0;
        } else {
            self.failures += 1;
            self.consecutive_failures += 1;
        }
        self.consecutive_slow =
            if category.is_empty() && duration_seconds - self.waited_seconds > 5. {
                self.consecutive_slow + 1
            } else {
                0
            };
        self.category = category;
    }
}
/// What one probe run reported: its failure category, empty when it passed, and the
/// catch-up wait it reported.
struct Outcome {
    block: Option<(u32, String)>,
    category: String,
    waited_seconds: f64,
    /// Why a failed run failed, from the probe's JSON `detail` or its last
    /// stderr line, for the journal only (see [`log_detail`]).
    detail: String,
}

/// One bounded, single-line description of a probe failure: control
/// characters become spaces and the text stops at 300 characters. It goes to
/// the journal, never to the public monitor status, which carries no request
/// contents. Probe errors can name request URLs, so a probe URL must not
/// embed a secret in its path or query.
fn log_detail(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .trim()
        .chars()
        .take(300)
        .collect()
}
pub type Shared = Arc<RwLock<BTreeMap<String, Probe>>>;
/// Services a probe may report: Status, the v12 Transparent history, the receiver
/// directory, the one-query txid display and two Recovery origins for each pool.
pub const SERVICES: [&str; 10] = [
    "status",
    "transparent",
    "receiver",
    "txid",
    "recovery_query",
    "recovery_wallet",
    "recovery_sapling_query",
    "recovery_sapling_wallet",
    "recovery_orchard_query",
    "recovery_orchard_wallet",
];
/// Parses the probe config: each service at most once, an absolute command, a
/// 1–45 second timeout.
fn parse(bytes: &[u8]) -> Result<Vec<Config>> {
    let configs: Vec<Config> = serde_json::from_slice(bytes)?;
    let mut names = std::collections::BTreeSet::new();
    for config in &configs {
        anyhow::ensure!(
            SERVICES.contains(&config.service.as_str())
                && names.insert(config.service.clone())
                && !config.command.is_empty()
                && PathBuf::from(&config.command[0]).is_absolute()
                && (1..=45).contains(&config.timeout_seconds),
            "invalid service probe config"
        );
    }
    Ok(configs)
}
pub type Rollout = Arc<RwLock<pir_apm::recovery::Stages>>;
pub fn start(rollout: Rollout) -> Result<Shared> {
    let shared = Shared::default();
    let Some(path) = std::env::var_os("PIR_MONITOR_SERVICE_PROBES_CONFIG") else {
        return Ok(shared);
    };
    let configs = parse(&std::fs::read(path)?)?;
    for config in configs {
        let output = shared.clone();
        let rollout = rollout.clone();
        let route = pir_apm::recovery::ROUTES
            .into_iter()
            .find(|(_, name)| *name == config.service);
        tokio::spawn(async move {
            output
                .write()
                .await
                .insert(config.service.clone(), Probe::default());
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let generation = if let Some((phase, _)) = route {
                    let stages = rollout.read().await;
                    let Some(stage) = stages.get(phase).filter(|s| s.enabled()) else {
                        continue;
                    };
                    stage.generation.clone()
                } else {
                    String::new()
                };
                let began = Instant::now();
                let result =
                    tokio::time::timeout(Duration::from_secs(config.timeout_seconds), run(&config))
                        .await;
                let block = result
                    .as_ref()
                    .ok()
                    .and_then(|r| r.as_ref().ok())
                    .and_then(|o| o.block.clone());
                let (category, waited, detail) = match result {
                    Ok(Ok(outcome)) => (outcome.category, outcome.waited_seconds, outcome.detail),
                    Ok(Err(error)) => ("probe_unavailable".into(), 0., error.to_string()),
                    Err(_) => (
                        "deadline".into(),
                        0.,
                        format!("no result within {}s", config.timeout_seconds),
                    ),
                };
                // The category alone could not explain the 2026-11-09 receiver
                // `request_failed` page; keep the probe's own reason.
                if !category.is_empty() && route.is_none() {
                    eprintln!(
                        "service probe {} failed: {category}: {}",
                        config.service,
                        log_detail(&detail)
                    );
                }
                let mut data = output.write().await;
                let probe = data.get_mut(&config.service).unwrap();
                if probe.generation != generation {
                    *probe = Probe {
                        generation,
                        ..Default::default()
                    };
                }
                probe.block = block;
                probe.record(category, began.elapsed().as_secs_f64(), waited, unix_time());
            }
        });
    }
    Ok(shared)
}
async fn run(config: &Config) -> Result<Outcome> {
    use tokio::io::AsyncReadExt;
    let mut child = tokio::process::Command::new(&config.command[0])
        .args(&config.command[1..])
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let read = |stream: Box<dyn tokio::io::AsyncRead + Unpin + Send>| async move {
        let mut data = Vec::new();
        stream.take(65537).read_to_end(&mut data).await?;
        Ok::<_, std::io::Error>(data)
    };
    let (out, err) = tokio::try_join!(read(Box::new(stdout)), read(Box::new(stderr)))?;
    if out.len() > 65536 || err.len() > 65536 {
        child.kill().await?;
        return Ok(Outcome {
            block: None,
            category: "invalid_probe_output".into(),
            waited_seconds: 0.,
            detail: "output over 64 KiB".into(),
        });
    }
    let status = child.wait().await?;
    let text = String::from_utf8_lossy(&out);
    let value = text
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<serde_json::Value>(line).ok());
    let waited_seconds = value
        .as_ref()
        .and_then(|v| v["waited_seconds"].as_f64())
        .filter(|w| w.is_finite())
        .unwrap_or(0.);
    // Prefer the probe's own `detail`, then the stderr line that names the
    // error (a trailing backtrace hint or usage line says nothing), then the
    // probe's own category and exit status.
    let stderr = String::from_utf8_lossy(&err);
    let lines: Vec<&str> = stderr.lines().filter(|l| !l.trim().is_empty()).collect();
    let detail = value
        .as_ref()
        .map(|v| &v["detail"])
        .filter(|d| !d.is_null() && d.as_str() != Some(""))
        .map(|d| d.as_str().map_or_else(|| d.to_string(), String::from))
        .or_else(|| {
            lines
                .iter()
                .rev()
                .find(|l| l.contains("Error") || l.contains("panicked at"))
                .or(lines.last())
                .map(|l| l.to_string())
        })
        .unwrap_or_else(|| {
            let category = value
                .as_ref()
                .and_then(|v| v["category"].as_str())
                .unwrap_or("none");
            format!("no detail; probe category {category}, exit {status}")
        });
    let block = value.as_ref().and_then(|v| {
        let height = u32::try_from(v["height"].as_u64()?).ok()?;
        let hash = v["hash"].as_str()?;
        (hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| (height, hash.to_owned()))
    });
    let recovery = config.service.starts_with("recovery_");
    let outcome = |category: &str| {
        Ok(Outcome {
            block: if recovery && category.is_empty() {
                block.clone()
            } else {
                None
            },
            category: category.into(),
            waited_seconds: if recovery { 0. } else { waited_seconds },
            detail: detail.clone(),
        })
    };
    if let Some(v) = value {
        if v["category"].as_str() == Some("answer_mismatch") {
            return outcome("answer_mismatch");
        }
        if v["category"].as_str() == Some("oracle_invalid") {
            return outcome("oracle_invalid");
        }
        if status.success()
            && (v["passed"].as_bool() == Some(true)
                || (v["phase"].as_str() == Some("live_encrypted_probe")
                    && v["correct"].as_u64() == v["queries"].as_u64()
                    && v["correct"].as_u64().is_some_and(|n| n > 0)))
        {
            if recovery && (block.is_none() || v["passed"] != true) {
                return outcome("invalid_probe_output");
            }
            return outcome("");
        }
    }
    let err = String::from_utf8_lossy(&err);
    let category = if err.contains("differs from canonical block oracle") {
        "answer_mismatch"
    } else if err.contains("not canonical") || err.contains("raw block hash differs") {
        "oracle_invalid"
    } else if err.contains("cannot decode raw block") {
        "block_undecodable"
    } else {
        "request_failed"
    };
    outcome(category)
}
pub fn conditions(probes: &BTreeMap<String, Probe>, now: u64) -> Vec<Condition> {
    let mut result = Vec::new();
    for (service, p) in probes {
        let fresh = p.sampled_at > 0 && p.sampled_at <= now && now - p.sampled_at <= 90;
        for (name, firing, severity, hold, sample, threshold) in [
            (
                "progress",
                Some(!fresh),
                "critical",
                60,
                now,
                "probe sample unavailable for 90s, held 60s",
            ),
            (
                "latency",
                fresh.then_some(p.consecutive_slow >= 5),
                "warning",
                0,
                p.sampled_at,
                "five consecutive successful probes above 5 seconds",
            ),
            (
                "availability",
                fresh.then_some(p.consecutive_failures >= 3),
                "critical",
                0,
                p.sampled_at,
                "three consecutive failed probes",
            ),
            (
                "correctness",
                (fresh && (p.category.is_empty() || p.category == "answer_mismatch"))
                    .then_some(p.category == "answer_mismatch"),
                "critical",
                0,
                p.sampled_at,
                "decoded answer must match independent oracle",
            ),
            (
                "oracle",
                fresh.then_some(p.category == "oracle_invalid"),
                "warning",
                0,
                p.sampled_at,
                "oracle must remain canonical",
            ),
        ] {
            result.push(Condition {
                retired: false,
                key: format!("service_canary_{service}_{name}"),
                resource: service.clone(),
                severity: severity.into(),
                firing,
                observed: format!(
                    "{} consecutive failures; {}",
                    p.consecutive_failures,
                    if p.category.is_empty() {
                        "exact"
                    } else {
                        &p.category
                    }
                ),
                threshold: threshold.into(),
                hold_seconds: hold,
                window_seconds: 0,
                sample,
            });
        }
    }
    result
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn slow_and_missing_recovery_probes_use_the_existing_thresholds() {
        let mut p = Probe::default();
        let check = |p: &Probe, now, suffix: &str| {
            conditions(&BTreeMap::from([("recovery_query".into(), p.clone())]), now)
                .into_iter()
                .find(|c| c.key.ends_with(suffix))
                .unwrap()
        };
        for at in 1..=5 {
            p.record(String::new(), 5.1, 0., at);
            assert_eq!(check(&p, at, "latency").firing, Some(at == 5));
        }
        assert_eq!(check(&p, 95, "progress").firing, Some(false));
        let missing = check(&p, 96, "progress");
        assert_eq!(missing.firing, Some(true));
        assert_eq!(missing.hold_seconds, 60);
        assert_eq!(check(&p, 96, "correctness").firing, None);
    }
    #[test]
    fn routes_have_independent_incidents() {
        let mut bad = Probe::default();
        for at in 1..=3 {
            bad.record("request_failed".into(), 1., 0., at);
        }
        let mut good = Probe::default();
        good.record(String::new(), 1., 0., 3);
        let checks = conditions(
            &BTreeMap::from([
                ("recovery_query".into(), good),
                ("recovery_wallet".into(), bad),
            ]),
            3,
        );
        assert_eq!(
            checks
                .iter()
                .filter(|c| c.firing == Some(true))
                .map(|c| c.key.as_str())
                .collect::<Vec<_>>(),
            ["service_canary_recovery_wallet_availability"]
        );
    }
    #[tokio::test]
    async fn recovery_requires_a_served_block() {
        let mut config = Config {
            service: "recovery_query".into(),
            timeout_seconds: 1,
            command: vec!["/bin/echo".into(), r#"{"passed":true}"#.into()],
        };
        assert_eq!(run(&config).await.unwrap().category, "invalid_probe_output");
        config.command[1] =
            serde_json::json!({"passed":true,"height":10,"hash":"a".repeat(64)}).to_string();
        assert_eq!(
            run(&config).await.unwrap().block,
            Some((10, "a".repeat(64)))
        );
        config.command[1] = r#"{"passed":false,"category":"answer_mismatch"}"#.into();
        assert_eq!(run(&config).await.unwrap().category, "answer_mismatch");
    }
    #[test]
    fn log_detail_is_one_bounded_line() {
        assert_eq!(
            log_detail("  Error: Status(503)\n\tretry  "),
            "Error: Status(503)  retry"
        );
        assert_eq!(log_detail(&"x".repeat(400)).len(), 300);
    }
    /// Without a detail, the error line beats a trailing hint, and a silent
    /// probe still names its own category and exit status.
    #[tokio::test]
    async fn detail_falls_back_to_the_error_line_or_the_probe_category() {
        let run_with = |script: &str| Config {
            service: "transparent".into(),
            command: ["/bin/sh", "-c", script].map(String::from).into(),
            timeout_seconds: 5,
        };
        let outcome = run(&run_with(
            "echo 'Error: connection refused' >&2; echo 'note: run with RUST_BACKTRACE=1' >&2; exit 1",
        ))
        .await
        .unwrap();
        assert_eq!(outcome.detail, "Error: connection refused");
        let outcome = run(&run_with(
            r#"echo '{"passed":false,"category":"placement_unknown","detail":""}'; exit 1"#,
        ))
        .await
        .unwrap();
        assert!(
            outcome.detail.contains("placement_unknown"),
            "{}",
            outcome.detail
        );
    }
    /// A probe that reports JSON keeps its `detail`, so a `request_failed`
    /// from the receiver probe names the request that failed.
    #[tokio::test]
    async fn json_detail_is_kept_for_the_journal() {
        let config = Config {
            service: "receiver".into(),
            command: [
                "/bin/sh",
                "-c",
                r#"echo '{"passed":false,"category":"request_failed","detail":"inventory: HTTP 502"}'; exit 1"#,
            ]
            .map(String::from)
            .into(),
            timeout_seconds: 5,
        };
        let outcome = run(&config).await.unwrap();
        assert_eq!(outcome.category, "request_failed");
        assert_eq!(outcome.detail, "inventory: HTTP 502");
    }
    #[test]
    fn config_accepts_each_known_service_once() {
        let probe = |service: &str| serde_json::json!({"service": service, "command": ["/usr/local/bin/canary"], "timeout_seconds": 30});
        let all: Vec<_> = SERVICES.iter().map(|s| probe(s)).collect();
        let parsed = parse(&serde_json::to_vec(&all).unwrap()).unwrap();
        assert_eq!(
            parsed
                .iter()
                .map(|c| c.service.as_str())
                .collect::<Vec<_>>(),
            SERVICES
        );
        for bad in [
            vec![probe("enhance")],
            vec![probe("txid"), probe("txid")],
            vec![
                serde_json::json!({"service": "txid", "command": ["canary"], "timeout_seconds": 30}),
            ],
            vec![
                serde_json::json!({"service": "txid", "command": ["/bin/c"], "timeout_seconds": 46}),
            ],
        ] {
            assert!(parse(&serde_json::to_vec(&bad).unwrap()).is_err());
        }
    }
    #[test]
    fn txid_probe_conditions_are_keyed_by_service() {
        let data = BTreeMap::from([(
            "txid".to_string(),
            Probe {
                sampled_at: 100,
                category: "answer_mismatch".into(),
                ..Default::default()
            },
        )]);
        let c = conditions(&data, 110);
        let correctness = c
            .iter()
            .find(|c| c.key == "service_canary_txid_correctness")
            .unwrap();
        assert_eq!(correctness.firing, Some(true));
        assert_eq!(correctness.resource, "txid");
    }
    /// A run counts as slow by the time it took beyond the catch-up wait it reported,
    /// and a failure or a fast run ends a slow streak.
    #[test]
    fn a_reported_catch_up_wait_is_not_latency() {
        let mut probe = Probe::default();
        probe.record(String::new(), 14., 10., 1);
        assert_eq!((probe.consecutive_slow, probe.waited_seconds), (0, 10.));
        probe.record(String::new(), 14., 8., 2);
        probe.record(String::new(), 6., 0., 3);
        assert_eq!(probe.consecutive_slow, 2);
        // A reported wait never exceeds the run it is part of.
        probe.record(String::new(), 6., 60., 4);
        assert_eq!((probe.consecutive_slow, probe.waited_seconds), (0, 6.));
        probe.record(String::new(), 6., 0., 5);
        probe.record("request_failed".into(), 6., 0., 6);
        assert_eq!((probe.consecutive_slow, probe.consecutive_failures), (0, 1));
        assert_eq!((probe.successes, probe.failures), (5, 1));
    }
    #[test]
    fn unavailable_oracle_cannot_recover_correctness_incident() {
        let data = BTreeMap::from([(
            "transparent".into(),
            Probe {
                sampled_at: 100,
                category: "oracle_invalid".into(),
                ..Default::default()
            },
        )]);
        let c = conditions(&data, 110);
        assert_eq!(
            c.iter()
                .find(|c| c.key.ends_with("correctness"))
                .unwrap()
                .firing,
            None
        );
    }
    /// A failed run's stderr names its category; these are the Status probe's messages.
    #[tokio::test]
    async fn status_probe_errors_name_their_category() {
        for (stderr, category) in [
            (
                r#"Error: Block("cannot decode raw block: unknown consensus branch ID 0x77190ad9")"#,
                "block_undecodable",
            ),
            (
                r#"Error: "live encrypted answer differs from canonical block oracle""#,
                "answer_mismatch",
            ),
            (
                r#"Error: "live manifest anchor is not canonical""#,
                "oracle_invalid",
            ),
            ("Error: Status(503)", "request_failed"),
        ] {
            let config = Config {
                service: "status".into(),
                command: ["/bin/sh", "-c", r#"printf %s "$0" >&2; exit 1"#, stderr]
                    .map(String::from)
                    .into(),
                timeout_seconds: 5,
            };
            let outcome = run(&config).await.unwrap();
            assert_eq!(outcome.category, category);
            // The failure keeps the probe's own reason for the journal.
            assert_eq!(outcome.detail, stderr);
        }
    }
}
