//! Recovery stages share a deployment record, independent of service health.
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

pub const STAGES: [&str; 4] = ["publisher", "query", "query-edge", "wallet-edge"];
pub const ROUTES: [(&str, &str); 2] = [
    ("query-edge", "recovery_query"),
    ("wallet-edge", "recovery_wallet"),
];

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
        let Ok(marker) = std::fs::read_to_string(dir.join(name)) else {
            known = false;
            continue;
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
        for key in STAGES {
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
}
