use super::{age, chart, escape, merged, number, timing_row, History, Point};
use crate::quality::recovery::{Sample, View};
use pir_apm::{
    incidents::Incident,
    recovery::{ROUTES, STAGES},
};
use std::fmt::Write;

fn label(phase: &str) -> &'static str {
    match phase {
        "publisher" => "Shared publisher",
        "query" => "Unified Query 02",
        "query-edge" => "Query 02 HTTPS",
        _ => "Unified wallet HTTPS",
    }
}

fn health(s: &Sample) -> &'static str {
    if s.gauge("capacity_exceeded") == Some(1.) {
        "Capacity exceeded"
    } else if s.gauge("probe_answer_mismatch") == Some(1.) {
        "Witness mismatch"
    } else if s.gauge("probe_passed") == Some(0.) {
        "Probe failed"
    } else if s.gauge("height").is_none() {
        if s.values
            .counters
            .get("withdrawals")
            .is_some_and(|n| *n > 0.)
        {
            "Withdrawn"
        } else {
            "Syncing"
        }
    } else if s.canonical == Some(false) {
        "Noncanonical block"
    } else if s.canonical.is_none() {
        "Chain check unavailable"
    } else if s.gauge("probe_passed") == Some(1.) {
        "Probe passed"
    } else if s.gauge("lag").is_some_and(|n| n > 0.) {
        "Behind"
    } else {
        "At tip"
    }
}

// Pad both ends and holes inside the selected time range. Missing bins break SVG paths.
fn timeline(history: &[Point], now: u64, seconds: u64) -> Vec<Point> {
    let width = match seconds {
        3600 => 60,
        86400 => 300,
        _ => 1800,
    };
    let start = now.saturating_sub(seconds) / width * width;
    (start..=now)
        .step_by(width as usize)
        .map(|at| {
            history
                .binary_search_by_key(&at, |p| p.at)
                .map(|i| history[i].clone())
                .unwrap_or_else(|_| Point {
                    at,
                    ..Default::default()
                })
        })
        .collect()
}

pub(super) fn render(
    out: &mut String,
    view: &View,
    h: Option<&History>,
    incidents: &[Incident],
    now: u64,
    seconds: u64,
) {
    if !view.known || now.saturating_sub(view.sampled_at) > 45 {
        out.push_str("<p class=warn>Deployment state unknown. Last confirmed stages shown.</p>");
    }
    out.push_str("<style>.recovery-charts{display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(min(100%,380px),1fr))}.recovery-charts figure{margin:10px 0}.recovery-charts figcaption{font-size:13px}section:target{outline:2px solid var(--gold)}</style>");
    out.push_str("<p>Each probe checks a known note against the served root. The node independently verifies the block hash. No independent recovery root is available.</p><div class=table-wrap><table><tr><th>Stage</th><th>Mode</th><th>Observation</th><th>Height</th><th>Blocks behind node</th><th>Sample age</th></tr>");
    for phase in STAGES {
        let stage = view.stages.get(phase);
        let sample = view.samples.get(phase);
        let fresh = sample.filter(|s| s.fresh(phase, now));
        let mode = match stage {
            None => "Unknown",
            Some(s) if !s.enabled() => "Off",
            Some(s) if s.active => "Active",
            _ => "Shadow",
        };
        let status = match stage {
            None => "Unknown",
            Some(s) if !s.enabled() => "Awaiting activation",
            _ => fresh.map_or("Missing or stale", health),
        };
        let gauge = |k| {
            fresh
                .and_then(|s| s.gauge(k))
                .map_or_else(|| "—".to_owned(), |v| format!("{v:.0}"))
        };
        let _=write!(out,"<tr><th><a href='#{phase}'>{}</a></th><td>{mode}</td><td>{status}</td><td>{}</td><td>{}</td><td>{}</td></tr>",label(phase),gauge("height"),gauge("lag"),age(now,sample.map(|s|s.at as f64)));
    }
    out.push_str("</table></div><p>Blank intervals have no observations. Memory and disk cover each shared host. Request totals include probes.</p>");
    for phase in STAGES {
        let _ = write!(
            out,
            "<section class=card id='{phase}'><h2>{}</h2>",
            label(phase)
        );
        let Some(stage) = view.stages.get(phase).filter(|s| s.enabled()) else {
            out.push_str("</section>");
            continue;
        };
        let _ = write!(
            out,
            "<p>{}</p>",
            stage.first_valid.map_or_else(
                || "Waiting for the first verified sample".to_string(),
                |t| format!("First verified sample {} ago", age(now, Some(t as f64)))
            )
        );
        for c in incidents
            .iter()
            .filter(|i| i.active)
            .filter_map(|i| i.condition.as_ref())
            .filter(|c| c.key.starts_with(&format!("recovery_{phase}_")))
        {
            let _ = write!(
                out,
                "<p class=warn>{} · {}</p>",
                escape(&c.severity),
                escape(&c.threshold)
            );
        }
        let edge = phase.ends_with("-edge");
        if let Some((_, service)) = ROUTES.iter().find(|(p, _)| *p == phase) {
            for key in view.probe_incidents.iter().filter(|s| s.contains(service)) {
                let _ = write!(out, "<p class=warn>Monitor incident · {}</p>", escape(key));
            }
        }
        if let Some(s) = view.samples.get(phase).filter(|s| s.fresh(phase, now)) {
            let n = |k: &str| {
                s.gauge(k).map_or_else(
                    || "Unavailable".to_string(),
                    |v| {
                        if k == "probe_duration_seconds" {
                            format!("{v:.3}")
                        } else {
                            format!("{v:.0}")
                        }
                    },
                )
            };
            if let Some(hash) = &s.hash {
                let _ = write!(out, "<pre>Block {}</pre>", escape(hash));
            }
            if edge {
                let _=write!(out,"<p>Encrypted check {} s · {} consecutive failures · {} consecutive slow checks</p>",n("probe_duration_seconds"),n("probe_consecutive_failures"),n("probe_consecutive_slow"));
            } else {
                let _ = write!(
                    out,
                    "<p>Last advance {} ago · {} of {} notes · {} table bytes · {} withdrawals</p>",
                    age(now, s.gauge("advanced_at")),
                    n("notes"),
                    n("max_notes"),
                    n("table_bytes"),
                    number(s.values.counters.get("withdrawals").copied())
                );
                if phase == "publisher" {
                    let _ = write!(
                        out,
                        "<p>Journal height {} · {} reorgs · capacity stop height {}</p>",
                        n("journal_height"),
                        number(s.values.counters.get("reorgs").copied()),
                        n("blocked_height")
                    );
                } else {
                    let _=write!(out,"<p>{} blocks behind publisher · Fetch includes local cache verification.</p>",n("replica_lag"));
                }
            }
        }
        let rows = h
            .and_then(|h| h.get(phase))
            .map(Vec::as_slice)
            .unwrap_or_default();
        if rows.is_empty() {
            out.push_str("<p>No history in this range.</p></section>");
            continue;
        }
        let points = timeline(rows, now, seconds);
        let mut gauges = vec![("lag", "blocks")];
        if edge {
            gauges.extend([
                ("probe_passed", "1 pass / 0 fail"),
                ("probe_duration_seconds", "seconds"),
            ]);
        } else {
            gauges.extend([
                ("notes", "notes"),
                ("table_bytes", "bytes"),
                ("memory_available_bytes", "shared host bytes"),
                ("disk_available_bytes", "shared host bytes"),
            ]);
            if phase == "query" {
                gauges.push(("replica_lag", "blocks behind publisher"));
            } else {
                gauges.push(("journal_height", "blocks"));
            }
        }
        out.push_str("<div class='recovery-charts'>");
        for (key, unit) in gauges {
            out.push_str(&chart(&points, key, unit, true, |p| {
                p.values.gauges.get(key).copied()
            }));
        }
        out.push_str("</div>");
        if !edge {
            let timers: &[&str] = if phase == "query" {
                &["fetch", "prepare", "query"]
            } else {
                &["build"]
            };
            out.push_str("<table><tr><th>Operation</th><th>Count</th><th>p50</th><th>p95</th><th>p99</th></tr>");
            for k in timers {
                if let Some(h) = merged(rows, k) {
                    out.push_str(&timing_row(k, Some(&h), true));
                }
            }
            out.push_str("</table><div class='recovery-charts'>");
            for k in timers {
                out.push_str(&chart(&points, k, "mean seconds", false, |p| {
                    let count = *p.values.counters.get(*k)?;
                    (count > 0.)
                        .then(|| {
                            p.values
                                .counters
                                .get(&format!("{k}_seconds"))
                                .map(|v| v / count)
                        })
                        .flatten()
                }));
            }
            let rates: &[&str] = if phase == "query" {
                &["query", "errors", "rejected", "prepare", "withdrawals"]
            } else {
                &["build", "reorgs", "withdrawals"]
            };
            for key in rates {
                out.push_str(&chart(&points, key, "per second", false, |p| {
                    p.values
                        .counters
                        .get(*key)
                        .map(|n| n / p.observed_seconds as f64)
                }));
            }
            out.push_str("</div>");
        }
        out.push_str("</section>");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn inactive_stages_and_missing_minutes_are_explicit() {
        let mut v = View {
            known: true,
            sampled_at: 7200,
            ..Default::default()
        };
        for key in STAGES {
            v.stages.insert(key.into(), Default::default());
        }
        let mut html = String::new();
        render(&mut html, &v, None, &[], 7200, 3600);
        assert_eq!(html.matches("Awaiting activation").count(), 4);
        assert!(!html.contains("At tip"));
        let points = timeline(
            &[Point {
                at: 4500,
                seconds: 60,
                ..Default::default()
            }],
            7200,
            3600,
        );
        assert_eq!(points.len(), 61);
        assert_eq!(points[15].seconds, 60);
        assert_eq!(points[14].seconds, 0);
    }
}
