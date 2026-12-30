//! Runtime-selectable PIR engine wrapper ([`IronwoodPirEngine`]) allowing publishers and query
//! hosts to dispatch uniformly between [`MockPirBackend`] and [`NativeP8Backend`] (under
//! `feature = "native-reinspiring"`).

use std::fmt;
use std::sync::Arc;

#[cfg(feature = "native-reinspiring")]
use zakura_pir_client::native::NativeSecret;

use super::backend::{PirBackend, PirDomain, PreparedPirTable};
use super::mock::{MockClientSecret, MockPirBackend, MockTableData};
#[cfg(feature = "native-reinspiring")]
use super::native_p8::{NativeP8Backend, NativeP8TableData};
use crate::error::PirError;
use crate::protocol::{MOCK_PROFILE_ID, PROFILE_ID, ROW_BYTES, TABLE_ROWS_COUNT};

/// Runtime-selectable prepared table data matching [`IronwoodPirEngine`].
#[derive(Debug)]
pub enum IronwoodTableData {
    /// Prepared table data produced by [`MockPirBackend`].
    Mock(MockTableData),
    /// Prepared table data produced by [`NativeP8Backend`].
    #[cfg(feature = "native-reinspiring")]
    NativeP8(NativeP8TableData),
}

/// Runtime-selectable ephemeral client secret matching [`IronwoodPirEngine`].
pub enum IronwoodClientSecret {
    /// Ephemeral client secret for [`MockPirBackend`].
    Mock(MockClientSecret),
    /// Ephemeral client secret for [`NativeP8Backend`].
    #[cfg(feature = "native-reinspiring")]
    NativeP8(Box<NativeSecret>),
}

/// Runtime-selectable PIR engine supporting `Mock` (always) and `NativeP8` (under
/// `feature = "native-reinspiring"`).
#[derive(Clone)]
pub enum IronwoodPirEngine {
    /// Deterministic test-only mock PIR backend.
    Mock(MockPirBackend),
    /// Production native P8 `reinspiring` PIR backend.
    #[cfg(feature = "native-reinspiring")]
    NativeP8(Arc<NativeP8Backend>),
}

impl IronwoodPirEngine {
    /// Constructs a mock engine for `(domain, genesis_hash)`.
    pub fn mock(domain: PirDomain, genesis_hash: [u8; 32]) -> Self {
        Self::Mock(MockPirBackend::new(domain, genesis_hash))
    }

    /// Constructs a production native P8 `reinspiring` engine for `(domain, genesis_hash)`.
    #[cfg(feature = "native-reinspiring")]
    pub fn native_p8(domain: PirDomain, genesis_hash: [u8; 32]) -> Self {
        Self::NativeP8(Arc::new(NativeP8Backend::new(domain, genesis_hash)))
    }

    /// Returns the protocol domain of this engine.
    pub fn domain(&self) -> PirDomain {
        match self {
            Self::Mock(b) => b.domain(),
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => b.domain(),
        }
    }

    /// Returns the 32-byte `genesis_hash` bound to this engine.
    pub fn genesis_hash(&self) -> &[u8; 32] {
        match self {
            Self::Mock(b) => b.genesis_hash(),
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => b.genesis_hash(),
        }
    }

    /// Returns `true` iff this engine uses the production native P8 backend.
    pub fn is_native_p8(&self) -> bool {
        match self {
            Self::Mock(_) => false,
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(_) => true,
        }
    }

    /// Returns the map `profile` identifier corresponding to this engine backend
    /// ([`PROFILE_ID`] for native P8, [`MOCK_PROFILE_ID`] for test-only mock).
    pub fn profile_id(&self) -> &'static str {
        if self.is_native_p8() {
            PROFILE_ID
        } else {
            MOCK_PROFILE_ID
        }
    }
}

impl PirBackend for IronwoodPirEngine {
    type PreparedTableData = IronwoodTableData;
    type ClientSecret = IronwoodClientSecret;

    fn prepare_registry_table(
        &self,
        rows: &[u8],
        entries_count: u32,
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        match self {
            Self::Mock(b) => {
                let p = b.prepare_registry_table(rows, entries_count)?;
                Ok(PreparedPirTable {
                    data: Arc::new(IronwoodTableData::Mock(
                        Arc::try_unwrap(p.data).expect("fresh Arc has single owner"),
                    )),
                    public_setup: p.public_setup,
                    public_sha256: p.public_sha256,
                    rows_sha256: p.rows_sha256,
                })
            }
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => {
                let p = b.prepare_registry_table(rows, entries_count)?;
                Ok(PreparedPirTable {
                    data: Arc::new(IronwoodTableData::NativeP8(
                        Arc::try_unwrap(p.data).expect("fresh Arc has single owner"),
                    )),
                    public_setup: p.public_setup,
                    public_sha256: p.public_sha256,
                    rows_sha256: p.rows_sha256,
                })
            }
        }
    }

    fn prepare_discovery_table(
        &self,
        rows: &[u8],
        row_counts: &[u8; TABLE_ROWS_COUNT as usize],
    ) -> Result<PreparedPirTable<Self::PreparedTableData>, PirError> {
        match self {
            Self::Mock(b) => {
                let p = b.prepare_discovery_table(rows, row_counts)?;
                Ok(PreparedPirTable {
                    data: Arc::new(IronwoodTableData::Mock(
                        Arc::try_unwrap(p.data).expect("fresh Arc has single owner"),
                    )),
                    public_setup: p.public_setup,
                    public_sha256: p.public_sha256,
                    rows_sha256: p.rows_sha256,
                })
            }
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => {
                let p = b.prepare_discovery_table(rows, row_counts)?;
                Ok(PreparedPirTable {
                    data: Arc::new(IronwoodTableData::NativeP8(
                        Arc::try_unwrap(p.data).expect("fresh Arc has single owner"),
                    )),
                    public_setup: p.public_setup,
                    public_sha256: p.public_sha256,
                    rows_sha256: p.rows_sha256,
                })
            }
        }
    }

    fn evaluate_query(
        &self,
        table: &Self::PreparedTableData,
        query_payload: &[u8],
        scratch: &mut [u64],
    ) -> Result<Vec<u8>, PirError> {
        match (self, table) {
            (Self::Mock(b), IronwoodTableData::Mock(t)) => {
                b.evaluate_query(t, query_payload, scratch)
            }
            #[cfg(feature = "native-reinspiring")]
            (Self::NativeP8(b), IronwoodTableData::NativeP8(t)) => {
                b.evaluate_query(t, query_payload, scratch)
            }
            #[cfg(feature = "native-reinspiring")]
            _ => Err(PirError::Engine {
                reason: "table data variant does not match IronwoodPirEngine mode".to_owned(),
            }),
        }
    }

    fn prepare_client_query(
        &self,
        row_index: u32,
    ) -> Result<(Self::ClientSecret, Vec<u8>), PirError> {
        match self {
            Self::Mock(b) => {
                let (sec, q) = b.prepare_client_query(row_index)?;
                Ok((IronwoodClientSecret::Mock(sec), q))
            }
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => {
                let (sec, q) = b.prepare_client_query(row_index)?;
                Ok((IronwoodClientSecret::NativeP8(Box::new(sec)), q))
            }
        }
    }

    fn decode_client_reply(
        &self,
        secret: &Self::ClientSecret,
        public_setup: &[u8],
        reply_payload: &[u8],
    ) -> Result<[u8; ROW_BYTES as usize], PirError> {
        match (self, secret) {
            (Self::Mock(b), IronwoodClientSecret::Mock(sec)) => {
                b.decode_client_reply(sec, public_setup, reply_payload)
            }
            #[cfg(feature = "native-reinspiring")]
            (Self::NativeP8(b), IronwoodClientSecret::NativeP8(sec)) => {
                b.decode_client_reply(sec, public_setup, reply_payload)
            }
            #[cfg(feature = "native-reinspiring")]
            _ => Err(PirError::Engine {
                reason: "client secret variant does not match IronwoodPirEngine mode".to_owned(),
            }),
        }
    }
}

impl fmt::Debug for IronwoodPirEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Mock(b) => f.debug_tuple("IronwoodPirEngine::Mock").field(b).finish(),
            #[cfg(feature = "native-reinspiring")]
            Self::NativeP8(b) => f
                .debug_struct("IronwoodPirEngine::NativeP8")
                .field("domain", &b.domain())
                .finish(),
        }
    }
}
