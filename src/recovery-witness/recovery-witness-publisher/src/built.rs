//! The prepared rows of a tree: one table for Ironwood, a table set for Sapling and Orchard.
use pir_publication::PublishedObjectStore;
use recovery_witness_shared::{Error, RowData, Rows};
use zakura_pir_publisher::recovery_witness::{
    BlockHash, BuiltSet, BuiltTable, Head, NoteTree, Pool, PublishError, SetRows, TableRows,
};

/// The rows of a tree's full groups, copied out before they are prepared.
pub(super) enum Copied {
    Table(TableRows),
    Set(SetRows),
}

/// Prepared rows, which the heads of the same full groups name.
pub(super) enum Built {
    Table(BuiltTable),
    /// Without the rows themselves, which the object store holds.
    Set(BuiltSet),
}

impl Copied {
    pub fn of(tree: &NoteTree, pool: Pool) -> Option<Self> {
        match pool {
            Pool::Ironwood => tree.rows().map(Self::Table),
            Pool::Sapling | Pool::Orchard => tree.set_rows().map(Self::Set),
        }
    }

    /// Prepares the rows and stores them. A table that `earlier` already has is stored again
    /// but not prepared again, and preparing is what takes long.
    pub fn build(
        self,
        earlier: Option<Built>,
        objects: &PublishedObjectStore,
    ) -> Result<(Built, Rows), Error> {
        match self {
            Self::Table(rows) => {
                let built = rows.build()?;
                let rows = Rows {
                    manifest: built.table().manifest.encode()?,
                    data: RowData::Table(objects.store(&built.table().data)?),
                };
                Ok((Built::Table(built), rows))
            }
            Self::Set(rows) => {
                let mut built = rows.build(|rows, digest| match &earlier {
                    Some(Built::Set(earlier)) => known(earlier, rows, digest),
                    _ => None,
                })?;
                let mut tables = Vec::new();
                for table in built.take_tables() {
                    tables.push(objects.store(&table)?);
                }
                let rows = Rows {
                    manifest: built.manifest().encode()?,
                    data: RowData::Set(tables),
                };
                Ok((Built::Set(built), rows))
            }
        }
    }
}

/// The public setup `earlier` has for a table with these rows.
fn known(earlier: &BuiltSet, rows: u32, digest: &[u8; 32]) -> Option<Vec<u8>> {
    let manifest = earlier.manifest();
    let same_size = manifest.split().is_ok_and(|split| split.rows() == rows);
    let table = manifest.data_sha256.iter().position(|d| d == digest)?;
    same_size.then(|| earlier.publics()[table].clone())
}

impl Built {
    /// The full groups these rows cover.
    pub fn groups(&self) -> u32 {
        match self {
            Self::Table(table) => table.table().manifest.groups,
            Self::Set(set) => set.manifest().groups,
        }
    }

    /// The head of the present `tree`, naming `built`.
    pub fn head(
        built: Option<&Self>,
        tree: &NoteTree,
        height: u32,
        block: BlockHash,
    ) -> Result<Head, PublishError> {
        match built {
            None => tree.head(None, height, block),
            Some(Self::Table(table)) => tree.head(Some(table), height, block),
            Some(Self::Set(set)) => tree.set_head(Some(set), height, block),
        }
    }
}
