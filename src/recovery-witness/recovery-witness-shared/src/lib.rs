//! Immutable recovery objects exchanged between publisher and query replicas.
pub mod metrics;
use pir_publication::{
    ObjectReference, PublicationEnvelope, PublicationReference, PublicationScope,
};
use protocol::{
    Head, LAYOUT, Manifest, Pool, ROW_BYTES, SetManifest, expected_table, max_head_bytes,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub use zakura_pir_protocol::recovery_witness as protocol;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Subject = (u32, [u8; 32]);
pub type Current = PublicationEnvelope<Descriptor>;
pub const RETENTION: std::time::Duration = std::time::Duration::from_secs(600);
/// Only references, a block identity and one short encoded manifest.
pub const METADATA_LIMIT: u64 = 16 * 1024;

/// The names that keep one pool's publication, routes and state apart from the others'. Each
/// pool is a product of its own.
#[derive(Debug)]
pub struct Names {
    /// The product in both hosts' configuration and reports.
    pub product: &'static str,
    /// The publisher's distribution routes.
    pub provider: &'static str,
    /// The publisher's readiness route, below [`provider`](Self::provider).
    pub provider_health: &'static str,
    /// The publisher's metrics, for its operator.
    pub publisher_metrics: &'static str,
    /// The wallet routes, without the last slash.
    pub wallet: &'static str,
    distribution: &'static str,
}

pub const fn names(pool: Pool) -> &'static Names {
    match pool {
        Pool::Ironwood => &Names {
            product: "recovery_witness",
            provider: "/provider/recovery-witness/v1/",
            provider_health: "/provider/recovery-witness/v1/health",
            publisher_metrics: "/operator/recovery-witness/v1/metrics",
            wallet: "/recovery-witness/v1",
            distribution: "recovery-witness-distribution-v1",
        },
        Pool::Sapling => &Names {
            product: "recovery_witness_sapling",
            provider: "/provider/recovery-witness-sapling/v1/",
            provider_health: "/provider/recovery-witness-sapling/v1/health",
            publisher_metrics: "/operator/recovery-witness-sapling/v1/metrics",
            wallet: "/recovery-witness/v1/sapling",
            distribution: "recovery-witness-sapling-distribution-v1",
        },
        Pool::Orchard => &Names {
            product: "recovery_witness_orchard",
            provider: "/provider/recovery-witness-orchard/v1/",
            provider_health: "/provider/recovery-witness-orchard/v1/health",
            publisher_metrics: "/operator/recovery-witness-orchard/v1/metrics",
            wallet: "/recovery-witness/v1/orchard",
            distribution: "recovery-witness-orchard-distribution-v1",
        },
    }
}

/// `first_height` is the first block that can add a note to `pool`.
pub fn scope(genesis: [u8; 32], first_height: u32, pool: Pool) -> PublicationScope {
    PublicationScope {
        product: names(pool).distribution.into(),
        chain: genesis,
        source: Sha256::digest(first_height.to_le_bytes()).into(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Descriptor {
    pub block: Subject,
    pub recovery_epoch: u64,
    pub history_revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rows {
    pub manifest: Vec<u8>,
    pub data: RowData,
}
impl Rows {
    pub fn objects(&self) -> &[ObjectReference] {
        match &self.data {
            RowData::Table(table) => std::slice::from_ref(table),
            RowData::Set(tables) => tables,
        }
    }
    /// The bytes of all rows.
    pub fn bytes(&self) -> u64 {
        self.objects().iter().map(|table| table.bytes).sum()
    }
}
/// Where the rows are: one table for Ironwood, and a table set for Sapling and Orchard.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum RowData {
    Table(ObjectReference),
    Set(Vec<ObjectReference>),
}
/// What published rows cover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowManifest {
    Table(Manifest),
    Set(SetManifest),
}
impl RowManifest {
    fn groups(&self) -> u32 {
        match self {
            Self::Table(table) => table.groups,
            Self::Set(set) => set.groups,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    pub descriptor: Descriptor,
    pub network: String,
    pub head: ObjectReference,
    pub rows: Option<Rows>,
}
/// The name is also a single publisher directory component.
pub fn valid_network(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

impl Inventory {
    pub fn reference(&self, object: ObjectReference) -> PublicationReference<Descriptor> {
        let material =
            Sha256::digest(serde_json::to_vec(self).expect("recovery inventory serializes")).into();
        PublicationReference::new(material, object, self.descriptor.clone())
    }
    pub fn objects(&self) -> Vec<ObjectReference> {
        std::iter::once(self.head.clone())
            .chain(self.rows.iter().flat_map(Rows::objects).cloned())
            .collect()
    }
    /// Bound downloads before requesting any large object.
    pub fn validate(&self, first_height: u32, pool: Pool) -> Result<Option<RowManifest>, Error> {
        if self.descriptor.block.0 < first_height || !valid_network(&self.network) {
            return Err("unexpected recovery network or block height".into());
        }
        self.head.validate(max_head_bytes(pool) as u64)?;
        let Some(rows) = &self.rows else {
            return Ok(None);
        };
        let (manifest, rest, network, found, table_rows, tables) = match &rows.data {
            RowData::Table(_) => {
                let (table, rest) = Manifest::parse(&rows.manifest)?;
                let (network, found, rows) = (table.network.clone(), table.pool, table.rows);
                (RowManifest::Table(table), rest, network, found, rows, 1)
            }
            RowData::Set(_) => {
                let (set, rest) = SetManifest::parse(&rows.manifest)?;
                let (network, found, split) = (set.network.clone(), set.pool, set.split()?);
                let (rows, tables) = (split.rows(), split.tables());
                (RowManifest::Set(set), rest, network, found, rows, tables)
            }
        };
        let len = u64::from(table_rows) * ROW_BYTES as u64;
        for table in rows.objects() {
            table.validate(len)?;
        }
        if !rest.is_empty()
            || found != pool
            || network != self.network
            || rows.objects().len() != tables
            || rows.objects().iter().any(|table| table.bytes != len)
        {
            return Err("recovery manifest does not match the published rows".into());
        }
        Ok(Some(manifest))
    }
    pub fn decode(&self, bytes: &[u8], first_height: u32, pool: Pool) -> Result<Head, Error> {
        self.head.verify(bytes)?;
        let head = Head::parse(bytes, &self.network, pool, LAYOUT)?;
        let block = head.block();
        if (block.height, block.block_hash) != self.descriptor.block
            || self.validate(first_height, pool)?.map(|m| m.groups())
                != expected_table(&head)?.map(|_| head.table_groups())
        {
            return Err("recovery head does not match the inventory".into());
        }
        Ok(head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_pir_publisher::recovery_witness::NoteTree;
    use zakura_pir_query_server::recovery_witness::server::{Server, SetServer};

    /// A replica session is derived from the published table bytes, and a
    /// damaged head or a foreign network is refused before that table is used.
    #[test]
    fn a_replica_derives_the_same_session_from_the_published_bytes() -> Result<(), Error> {
        let mut tree = NoteTree::new("Mainnet", Pool::Ironwood)?;
        tree.append(0, &[[7; 32]; 255])?;
        let mut inventory = Inventory {
            descriptor: Descriptor {
                block: (1, [8; 32]),
                recovery_epoch: 1,
                history_revision: 0,
            },
            network: "Mainnet".into(),
            head: ObjectReference::for_bytes(&[0]),
            rows: None,
        };
        let head = tree.head(None, 1, [8; 32])?.encode("Mainnet")?;
        inventory.head = ObjectReference::for_bytes(&head);
        assert_eq!(
            expected_table(&inventory.decode(&head, 1, Pool::Ironwood)?)?,
            None
        );
        tree.append(255, &[[9; 32]])?;
        let built = tree.rows().unwrap().build()?;
        let data = built.table().data.clone();
        inventory.rows = Some(Rows {
            manifest: built.table().manifest.encode()?,
            data: RowData::Table(ObjectReference::for_bytes(&data)),
        });
        // The published form of a single table is the one released publishers use.
        let json = serde_json::to_value(&inventory)?;
        assert!(json["rows"]["data"]["sha256"].is_string());
        assert!(inventory.decode(&head, 1, Pool::Ironwood).is_err());
        let replica = Server::new(protocol::Table {
            manifest: built.table().manifest.clone(),
            data,
        })?;
        assert_eq!(replica.session_file(), built.session_file());
        assert_eq!(
            inventory.validate(1, Pool::Ironwood)?,
            Some(RowManifest::Table(built.table().manifest.clone()))
        );
        assert!(inventory.validate(1, Pool::Orchard).is_err());
        for count in [256, 257] {
            if count == 257 {
                tree.append(256, &[[10; 32]])?;
            }
            let bytes = tree.head(Some(&built), count, [8; 32])?.encode("Mainnet")?;
            inventory.descriptor.block.0 = count;
            inventory.head = ObjectReference::for_bytes(&bytes);
            let copy: Inventory = serde_json::from_slice(&serde_json::to_vec(&inventory)?)?;
            assert_eq!(
                expected_table(&copy.decode(&bytes, 1, Pool::Ironwood)?)?,
                Some(replica.id())
            );
            assert!(copy.decode(&bytes[1..], 1, Pool::Ironwood).is_err());
            let mut wrong = copy;
            wrong.network = "Testnet".into();
            assert!(wrong.decode(&bytes, 1, Pool::Ironwood).is_err());
        }
        Ok(())
    }

    /// The same for a table set, which another pool, a missing table or one of another length
    /// does not pass.
    #[test]
    fn a_replica_derives_the_same_set_from_the_published_tables() -> Result<(), Error> {
        let pool = Pool::Orchard;
        let mut tree = NoteTree::new("Mainnet", pool)?;
        tree.append(0, &[[7; 32]; 300])?;
        let mut built = tree.set_rows().unwrap().build(|_, _| None)?;
        let head = tree.set_head(Some(&built), 1, [8; 32])?.encode("Mainnet")?;
        let tables = built.take_tables();
        let inventory = Inventory {
            descriptor: Descriptor {
                block: (1, [8; 32]),
                recovery_epoch: 1,
                history_revision: 0,
            },
            network: "Mainnet".into(),
            head: ObjectReference::for_bytes(&head),
            rows: Some(Rows {
                manifest: built.manifest().encode()?,
                data: RowData::Set(
                    tables
                        .iter()
                        .map(|table| ObjectReference::for_bytes(table))
                        .collect(),
                ),
            }),
        };
        let copy: Inventory = serde_json::from_slice(&serde_json::to_vec(&inventory)?)?;
        let Some(RowManifest::Set(manifest)) = copy.validate(1, pool)? else {
            panic!("a set was published");
        };
        let replica = SetServer::new::<protocol::Error>(manifest, None, |t| Ok(tables[t].clone()))?;
        assert_eq!(
            expected_table(&copy.decode(&head, 1, pool)?)?,
            Some(replica.id())
        );
        assert!(copy.validate(1, Pool::Sapling).is_err());
        for damage in [
            (|tables| tables.clear()) as fn(&mut Vec<ObjectReference>),
            |tables| tables.push(tables[0].clone()),
            |tables| tables[0].bytes -= 1,
        ] {
            let mut wrong = copy.clone();
            let Some(Rows {
                data: RowData::Set(tables),
                ..
            }) = &mut wrong.rows
            else {
                unreachable!()
            };
            damage(tables);
            assert!(wrong.validate(1, pool).is_err());
        }
        Ok(())
    }

    #[test]
    fn no_two_pools_share_a_name() {
        let pools = [Pool::Sapling, Pool::Orchard, Pool::Ironwood].map(names);
        for (i, a) in pools.iter().enumerate() {
            for b in &pools[..i] {
                assert!(
                    a.product != b.product
                        && a.provider != b.provider
                        && a.wallet != b.wallet
                        && a.distribution != b.distribution
                );
            }
            assert_eq!(a.provider_health, format!("{}health", a.provider));
        }
    }
}
