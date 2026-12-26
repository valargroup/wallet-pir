//! Immutable recovery objects exchanged between publisher and query replicas.
pub mod metrics;
use pir_publication::{
    ObjectReference, PublicationEnvelope, PublicationReference, PublicationScope,
};
use protocol::{Head, LAYOUT, MAX_HEAD_BYTES, Manifest, Pool, ROW_BYTES, expected_table};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
pub use zakura_pir_protocol::recovery_witness as protocol;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Subject = (u32, [u8; 32]);
pub type Current = PublicationEnvelope<Descriptor>;
pub const PREFIX: &str = "/provider/recovery-witness/v1/";
pub const RETENTION: std::time::Duration = std::time::Duration::from_secs(600);
/// Only references, a block identity and one short encoded manifest.
pub const METADATA_LIMIT: u64 = 16 * 1024;

pub fn scope(genesis: [u8; 32], activation: u32) -> PublicationScope {
    PublicationScope {
        product: "recovery-witness-distribution-v1".into(),
        chain: genesis,
        source: Sha256::digest(activation.to_le_bytes()).into(),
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
    pub data: ObjectReference,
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
            .chain(self.rows.iter().map(|r| r.data.clone()))
            .collect()
    }
    /// Bound downloads before requesting any large object.
    pub fn validate(&self, activation: u32) -> Result<Option<Manifest>, Error> {
        if self.descriptor.block.0 < activation || !valid_network(&self.network) {
            return Err("unexpected recovery network or block height".into());
        }
        self.head.validate(MAX_HEAD_BYTES as u64)?;
        let Some(rows) = &self.rows else {
            return Ok(None);
        };
        let (manifest, rest) = Manifest::parse(&rows.manifest)?;
        let len = u64::from(manifest.rows) * ROW_BYTES as u64;
        rows.data.validate(len)?;
        if !rest.is_empty()
            || manifest.pool != Pool::Ironwood
            || manifest.network != self.network
            || rows.data.bytes != len
        {
            return Err("recovery manifest does not match the published rows".into());
        }
        Ok(Some(manifest))
    }
    pub fn decode(&self, bytes: &[u8], activation: u32) -> Result<Head, Error> {
        self.head.verify(bytes)?;
        let head = Head::parse(bytes, &self.network, Pool::Ironwood, LAYOUT)?;
        let block = head.block();
        if (block.height, block.block_hash) != self.descriptor.block
            || self.validate(activation)?.map(|m| m.groups)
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
    use zakura_pir_query_server::recovery_witness::server::Server;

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
        assert_eq!(expected_table(&inventory.decode(&head, 1)?)?, None);
        tree.append(255, &[[9; 32]])?;
        let built = tree.rows().unwrap().build()?;
        let data = built.table().data.clone();
        inventory.rows = Some(Rows {
            manifest: built.table().manifest.encode()?,
            data: ObjectReference::for_bytes(&data),
        });
        assert!(inventory.decode(&head, 1).is_err());
        let replica = Server::new(protocol::Table {
            manifest: inventory.validate(1)?.unwrap(),
            data,
        })?;
        assert_eq!(replica.session_file(), built.session_file());
        for count in [256, 257] {
            if count == 257 {
                tree.append(256, &[[10; 32]])?;
            }
            let bytes = tree.head(Some(&built), count, [8; 32])?.encode("Mainnet")?;
            inventory.descriptor.block.0 = count;
            inventory.head = ObjectReference::for_bytes(&bytes);
            let copy: Inventory = serde_json::from_slice(&serde_json::to_vec(&inventory)?)?;
            assert_eq!(
                expected_table(&copy.decode(&bytes, 1)?)?,
                Some(replica.id())
            );
            assert!(copy.decode(&bytes[1..], 1).is_err());
            let mut wrong = copy;
            wrong.network = "Testnet".into();
            assert!(wrong.decode(&bytes, 1).is_err());
        }
        Ok(())
    }
}
