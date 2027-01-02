//! For each pool, one publisher, one full replica and two independent encrypted checks.
use super::{
    data::{Histogram, Point, Reading, Values},
    SharedDashboard,
};
use crate::monitoring::Chain;
use pir_apm::{
    incidents::unix_time,
    recovery::{self, Stages, ROUTES, STAGES},
};
use serde::Serialize;
use serde_json::Value;
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

mod rules;
pub(crate) use rules::conditions;

#[derive(Default, Debug, Clone, Serialize)]
pub struct View {
    pub stages: Stages,
    pub known: bool,
    pub sampled_at: u64,
    pub samples: BTreeMap<String, Sample>,
    pub probe_incidents: Vec<String>,
    pub history_error: bool,
}
#[derive(Default, Debug, Clone, Serialize)]
pub struct Sample {
    pub at: u64,
    pub hash: Option<String>,
    pub values: Values,
    pub canonical: Option<bool>,
}
impl Sample {
    pub fn gauge(&self, name: &str) -> Option<f64> {
        self.values.gauges.get(name).copied()
    }
    pub fn fresh(&self, phase: &str, now: u64) -> bool {
        recent(self.at, now, if phase.ends_with("-edge") { 90 } else { 45 })
    }
}
fn recent(at: u64, now: u64, limit: u64) -> bool {
    at > 0 && at <= now && now - at <= limit
}
fn hash(v: &Value) -> Option<String> {
    v.as_str()
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_ascii_lowercase)
}
fn internal(host: &Value, now: u64) -> Option<(Reading, Option<String>)> {
    if !recent(host["at"].as_u64()?, now, 45) {
        return None;
    }
    let v = &host["recovery"];
    let at = v["sampled_at"].as_u64()?;
    if !recent(at, now, 45) {
        return None;
    }
    let stats = &v["stats"];
    let mut r = Reading {
        at,
        incarnation: Some(stats["started"].as_str()?.to_string()),
        ..Default::default()
    };
    let gauges = &mut r.values.gauges;
    let block = hash(&v["hash"]);
    if !v.get("height")?.is_null() {
        gauges.insert("height".into(), v["height"].as_u64()? as f64);
        block.as_ref()?;
    }
    gauges.insert("max_notes".into(), v["max_notes"].as_u64()? as f64);
    let blocked = v.get("capacity_exceeded_at")?;
    gauges.insert("capacity_exceeded".into(), f64::from(!blocked.is_null()));
    if !blocked.is_null() {
        gauges.insert("blocked_height".into(), blocked.as_u64()? as f64);
    }
    for k in [
        "memory_available_bytes",
        "memory_total_bytes",
        "disk_available_bytes",
        "disk_total_bytes",
    ] {
        if let Some(n) = host[k].as_u64() {
            gauges.insert(k.into(), n as f64);
        }
    }
    for k in ["journal_height", "notes", "table_bytes", "advanced_at"] {
        if let Some(n) = stats[k].as_u64() {
            gauges.insert(k.into(), n as f64);
        }
    }
    for k in ["reorgs", "withdrawals", "errors", "rejected"] {
        r.values
            .counters
            .insert(k.into(), stats[k].as_u64()? as f64);
    }
    for k in ["build", "query", "fetch", "prepare"] {
        let timer = &stats[k];
        let count = timer["count"].as_u64()? as f64;
        let mut counts = timer["buckets"]
            .as_array()?
            .iter()
            .map(|n| n.as_u64().map(|n| n as f64))
            .collect::<Option<Vec<_>>>()?;
        counts.push(count);
        let histogram = Histogram {
            bounds: vec![
                Some(0.01),
                Some(0.05),
                Some(0.1),
                Some(0.25),
                Some(0.5),
                Some(1.),
                Some(5.),
                None,
            ],
            counts,
        };
        if !histogram.valid() {
            return None;
        }
        r.values.histograms.insert(k.into(), histogram);
        r.values.counters.insert(k.into(), count);
        r.values
            .counters
            .insert(format!("{k}_seconds"), timer["seconds"].as_f64()?);
    }
    Some((r, block))
}

async fn canonical(
    client: &reqwest::Client,
    chain: &Chain,
    height: u64,
    expected: &str,
) -> Option<bool> {
    if height == chain.height {
        return Some(hash(&Value::String(chain.hash.clone()))? == expected);
    }
    let url = std::env::var("PIR_APM_CHAIN_RPC_URL").ok()?;
    let cookie = tokio::fs::read_to_string(std::env::var_os("PIR_APM_CHAIN_RPC_COOKIE")?)
        .await
        .ok()?;
    let (user, password) = cookie.trim().split_once(':')?;
    let v=client.post(url).basic_auth(user,Some(password))
        .json(&serde_json::json!({"jsonrpc":"1.0","id":"recovery","method":"getblockhash","params":[height]}))
        .send().await.ok()?.error_for_status().ok()?.json::<Value>().await.ok()?;
    if !v["error"].is_null() {
        return None;
    }
    Some(hash(&v["result"])? == expected)
}

fn probe(
    bytes: &[u8],
    status: &Value,
    phase: &str,
    generation: &str,
    now: u64,
) -> Option<(Reading, Option<String>)> {
    let (_, name) = ROUTES.iter().find(|(p, _)| *p == phase)?;
    if status["recovery"][phase]["generation"].as_str() != Some(generation) {
        return None;
    }
    let mut r = super::probe_read(bytes, name, now).ok()?;
    let block = &status["services"][*name]["block"];
    if r.values.gauges.get("probe_passed") == Some(&1.) {
        r.values
            .gauges
            .insert("height".into(), block[0].as_u64()? as f64);
        Some((r, Some(hash(&block[1])?)))
    } else {
        Some((r, None))
    }
}

type Batch = (Vec<(String, String, Point)>, Vec<super::capacity::Sample>);
pub fn start(
    dashboard: SharedDashboard,
    client: reqwest::Client,
    path: PathBuf,
    hosts: Option<PathBuf>,
    sender: tokio::sync::mpsc::Sender<Batch>,
) -> anyhow::Result<()> {
    let Some(dir) = std::env::var_os("PIR_APM_RECOVERY_DIR").map(PathBuf::from) else {
        return Ok(());
    };
    let cache = path.with_extension("recovery.json");
    let hosts = hosts.unwrap_or_else(|| path.with_file_name("hosts.json"));
    let monitor = std::env::var("PIR_APM_SERVICE_MONITOR_URL").ok();
    let mut stages = recovery::load(&cache)?;
    tokio::spawn(async move {
        let mut previous = BTreeMap::new();
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let now = unix_time();
            let mut next = stages.clone();
            let known = recovery::reconcile(&mut next, &dir, now);
            let hosts = tokio::fs::read(&hosts)
                .await
                .ok()
                .filter(|b| b.len() <= 262144)
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .unwrap_or_default();
            let bytes = match &monitor {
                Some(url)
                    if ROUTES
                        .iter()
                        .any(|(k, _)| next.get(*k).is_some_and(|s| s.enabled())) =>
                {
                    super::fetch(&client, url).await.unwrap_or_default()
                }
                _ => vec![],
            };
            let status = serde_json::from_slice::<Value>(&bytes).unwrap_or_default();
            let mut view = View {
                sampled_at: now,
                known,
                ..Default::default()
            };
            let chain = dashboard.read().await.monitoring.chain.clone();
            let mut points = Vec::new();
            for phase in STAGES {
                let Some(stage) = next.get_mut(phase).filter(|s| s.enabled()) else {
                    previous.remove(phase);
                    continue;
                };
                let edge = phase.ends_with("-edge");
                let approval = std::fs::read_to_string(dir.join(format!("{phase}.approved"))).ok();
                let approved = approval.as_deref().map(str::trim);
                if approved == Some("shadow") {
                    stage.active = false;
                }
                let reading = if edge {
                    probe(&bytes, &status, phase, &stage.generation, now)
                } else {
                    internal(&hosts[format!("recovery-{phase}")], now)
                };
                let Some((mut r, hash)) = reading else {
                    continue;
                };
                if r.at < stage.since {
                    continue;
                }
                let mut canonical_block = None;
                if let (Some(height), Some(expected)) =
                    (r.values.gauges.get("height").copied(), hash.as_deref())
                {
                    if !chain.error
                        && recent(chain.sampled_at, now, 45)
                        && height <= chain.height as f64
                    {
                        canonical_block = canonical(&client, &chain, height as u64, expected).await;
                        r.values
                            .gauges
                            .insert("lag".into(), chain.height as f64 - height);
                        if let Some(ok) = canonical_block {
                            r.values.gauges.insert("canonical".into(), f64::from(ok));
                        }
                    }
                    if let (pool, "query") = recovery::split(phase) {
                        let publisher =
                            pool.map_or("publisher".into(), |pool| format!("{pool}-publisher"));
                        if let Some(published) =
                            view.samples.get(&publisher).and_then(|s| s.gauge("height"))
                        {
                            r.values
                                .gauges
                                .insert("replica_lag".into(), (published - height).max(0.));
                        }
                    }
                }
                if known
                    && canonical_block == Some(true)
                    && r.values.gauges.get("capacity_exceeded") != Some(&1.)
                {
                    stage.observe(r.at, approved);
                }
                // Probe observations are gauges one minute apart, outside the counter delta window.
                let point = if edge {
                    Point {
                        at: r.at,
                        values: r.values.clone(),
                        ..Default::default()
                    }
                } else {
                    r.delta(previous.get(phase))
                };
                if previous.get(phase).is_none_or(|old| old.at < r.at) {
                    points.push(("recovery".into(), phase.into(), point));
                }
                view.samples.insert(
                    phase.into(),
                    Sample {
                        at: r.at,
                        hash,
                        values: r.values.clone(),
                        canonical: canonical_block,
                    },
                );
                previous.insert(phase, r);
            }
            if let Some(items) = status["incidents"].as_array() {
                for i in items.iter().filter(|i| i["active"] == true) {
                    if let Some(key) = i["condition"]["key"].as_str().filter(|k| {
                        k.starts_with("service_canary_recovery_")
                            && k.len() < 100
                            && k.bytes().all(|c| c.is_ascii_lowercase() || c == b'_')
                    }) {
                        view.probe_incidents.push(key.into());
                    }
                }
            }
            if stages != next {
                if recovery::save(&cache, &next).is_ok() {
                    stages = next;
                } else {
                    view.known = false;
                }
            }
            view.stages = stages.clone();
            view.history_error = !points.is_empty() && sender.try_send((points, vec![])).is_err();
            dashboard.write().await.quality.recovery = Some(view);
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn same_height_fork_and_incomplete_reference_are_different() {
        let client = reqwest::Client::new();
        let mut chain = Chain {
            height: 100,
            hash: "ab".repeat(32),
            ..Default::default()
        };
        assert_eq!(
            canonical(&client, &chain, 100, &chain.hash).await,
            Some(true)
        );
        assert_eq!(
            canonical(&client, &chain, 100, &"cd".repeat(32)).await,
            Some(false)
        );
        chain.hash.clear();
        assert_eq!(
            canonical(&client, &chain, 100, &"cd".repeat(32)).await,
            None
        );
    }

    #[test]
    fn probe_requires_this_activation_and_a_fresh_served_block() {
        let data = json!({"recovery":{"query-edge":{"generation":"current"}},
            "services":{"recovery_query":{"sampled_at":100,"category":"","block":[102,"ab".repeat(32)],"duration_seconds":0.1}}});
        let bytes = serde_json::to_vec(&data).unwrap();
        let read = |generation, now| probe(&bytes, &data, "query-edge", generation, now);
        assert!(read("old", 100).is_none());
        assert!(read("current", 191).is_none());
        assert_eq!(
            read("current", 190).unwrap().0.values.gauges["height"],
            102.
        );
    }
    #[test]
    fn private_samples_keep_only_aggregates_and_preserve_restart_gaps() {
        let timer = json!({"count":1,"buckets":[0,0,1,1,1,1,1],"seconds":0.08});
        let mut host = json!({"at":100,"memory_available_bytes":42,"recovery":{
          "hash":"ab".repeat(32),"height":110,"sampled_at":100,"max_notes":16777216,"capacity_exceeded_at":111,
          "stats":{"started":"1","notes":256,"query":timer,"fetch":timer,"prepare":timer,"build":timer,
            "errors":0,"rejected":0,"withdrawals":0,"reorgs":0,"payload":"never-export"}}});
        let (first, _) = internal(&host, 100).unwrap();
        assert_eq!(first.values.gauges["capacity_exceeded"], 1.);
        assert_eq!(first.values.gauges["memory_available_bytes"], 42.);
        assert!(!serde_json::to_string(&first.values)
            .unwrap()
            .contains("never-export"));
        assert!(internal(&host, 146).is_none());
        host["recovery"]["stats"]["started"] = json!("2");
        host["recovery"]["sampled_at"] = json!(115);
        let (next, _) = internal(&host, 115).unwrap();
        assert_eq!(next.delta(Some(&first)).discontinuities, 1);
    }
}
