//! Recovery stages share a deployment record, independent of service health.
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

/// What is checked. Ironwood's stages have no prefix, the older pools' name their pool.
pub const STAGES: [&str; 12] = [
    "publisher",
    "query",
    "query-edge",
    "wallet-edge",
    "sapling-publisher",
    "sapling-query",
    "sapling-query-edge",
    "sapling-wallet-edge",
    "orchard-publisher",
    "orchard-query",
    "orchard-query-edge",
    "orchard-wallet-edge",
];
/// The stages that the independent monitor checks, with the name of each one's probe.
pub const ROUTES: [(&str, &str); 6] = [
    ("query-edge", "recovery_query"),
    ("wallet-edge", "recovery_wallet"),
    ("sapling-query-edge", "recovery_sapling_query"),
    ("sapling-wallet-edge", "recovery_sapling_wallet"),
    ("orchard-query-edge", "recovery_orchard_query"),
    ("orchard-wallet-edge", "recovery_orchard_wallet"),
];

/// Splits a stage into its older pool, if it has one, and what it checks there.
pub fn split(stage: &str) -> (Option<&str>, &str) {
    for pool in ["sapling", "orchard"] {
        if let Some(role) = stage.strip_prefix(pool).and_then(|s| s.strip_prefix('-')) {
            return (Some(&stage[..pool.len()]), role);
        }
    }
    (None, stage)
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub generation: String,
    pub since: u64,
    pub first_valid: Option<u64>,
    pub active: bool,
}
impl Stage {
    pub fn enabled(&self) -> bool {
        !self.generation.is_empty()
    }
    pub fn observe(&mut self, at: u64, approved: Option<&str>) {
        if !self.enabled() || at < self.since {
            return;
        }
        let first = *self.first_valid.get_or_insert(at);
        if at.saturating_sub(first) >= 86400 && approved == Some(&self.generation) {
            self.active = true;
        }
    }
}

pub type Stages = BTreeMap<String, Stage>;
pub fn load(path: &Path) -> anyhow::Result<Stages> {
    match std::fs::read(path) {
        Ok(data) => Ok(serde_json::from_slice(&data)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Stages::default()),
        Err(e) => Err(e.into()),
    }
}
pub fn save(path: &Path, stages: &Stages) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(stages)?)?;
    std::fs::rename(tmp, path)?;
    Ok(())
}
pub fn reconcile(stages: &mut Stages, dir: &Path, now: u64) -> bool {
    let mut known = true;
    for name in STAGES {
        let marker = match std::fs::read_to_string(dir.join(name)) {
            Ok(marker) => marker,
            // An older pool that was never switched on has no marker yet.
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && split(name).0.is_some()
                    && !stages.contains_key(name) =>
            {
                continue;
            }
            Err(_) => {
                known = false;
                continue;
            }
        };
        let generation = match marker.trim() {
            "off" => "",
            v if v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()) => v,
            _ => {
                known = false;
                continue;
            }
        };
        if stages.get(name).is_none_or(|s| s.generation != generation) {
            stages.insert(
                name.into(),
                Stage {
                    generation: generation.into(),
                    since: now,
                    ..Default::default()
                },
            );
        }
    }
    known
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_marker_does_not_retire_checks_and_rollback_resets_review() {
        let dir = std::env::temp_dir().join(format!("recovery-{}", rand::random::<u64>()));
        std::fs::create_dir(&dir).unwrap();
        let cache = dir.join("cache.json");
        let mut stages = load(&cache).unwrap();
        for key in STAGES.into_iter().filter(|key| split(key).0.is_none()) {
            std::fs::write(dir.join(key), "off").unwrap();
        }
        let file = dir.join("query");
        let generation = "a".repeat(32);
        std::fs::write(&file, &generation).unwrap();
        assert!(reconcile(&mut stages, &dir, 500));
        let query = stages.get_mut("query").unwrap();
        query.observe(700, Some(&generation));
        assert!(!query.active);
        query.observe(87100, None);
        assert!(!query.active);
        query.observe(87101, Some(&generation));
        assert!(query.active);
        save(&cache, &stages).unwrap();
        let mut stages = load(&cache).unwrap();
        std::fs::remove_file(&file).unwrap();
        assert!(!reconcile(&mut stages, &dir, 87200));
        assert!(stages["query"].active);
        assert!(!stages["wallet-edge"].enabled());
        std::fs::write(&file, "off").unwrap();
        assert!(reconcile(&mut stages, &dir, 87300));
        assert!(!stages["query"].enabled());
        assert!(!stages["query"].active);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_older_pool_counts_only_once_it_was_switched_on() {
        let dir = std::env::temp_dir().join(format!("recovery-{}", rand::random::<u64>()));
        std::fs::create_dir(&dir).unwrap();
        for key in STAGES.into_iter().filter(|key| split(key).0.is_none()) {
            std::fs::write(dir.join(key), "off").unwrap();
        }
        let mut stages = Stages::default();
        assert!(reconcile(&mut stages, &dir, 500));
        assert!(!stages.contains_key("sapling-query"));
        let marker = dir.join("sapling-query");
        std::fs::write(&marker, "b".repeat(32)).unwrap();
        assert!(reconcile(&mut stages, &dir, 600));
        assert!(stages["sapling-query"].enabled());
        std::fs::remove_file(&marker).unwrap();
        assert!(!reconcile(&mut stages, &dir, 700));
        assert!(stages["sapling-query"].enabled());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn stages_name_their_pool_and_what_they_check() {
        assert_eq!(split("query-edge"), (None, "query-edge"));
        assert_eq!(split("sapling-query-edge"), (Some("sapling"), "query-edge"));
        assert_eq!(split("orchard-publisher"), (Some("orchard"), "publisher"));
    }
}
