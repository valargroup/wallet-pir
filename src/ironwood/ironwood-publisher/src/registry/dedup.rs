//! Startup-keyed SipHash-2-4 global deduplication index mapping `KeyDigest` to
//! canonical `rank_index`.

use std::collections::HashMap;
use std::hash::BuildHasher;

use ironwood_shared::KeyDigest;
use rand::RngCore;
use siphasher::sip::SipHasher24;

#[derive(Clone, Copy, Debug)]
struct SipHash24Builder {
    k0: u64,
    k1: u64,
}

impl BuildHasher for SipHash24Builder {
    type Hasher = SipHasher24;

    fn build_hasher(&self) -> Self::Hasher {
        SipHasher24::new_with_keys(self.k0, self.k1)
    }
}

/// DoS-resistant startup-keyed `KeyDigest -> rank_index` deduplication map.
///
/// Uses an OS-random 128-bit SipHash-2-4 seed by default (preventing offline
/// `ek`-grinding collision attacks) or an explicit deterministic seed in tests.
pub(super) struct KeyDedupIndex {
    entries: HashMap<KeyDigest, u32, SipHash24Builder>,
}

impl KeyDedupIndex {
    /// Initializes an empty deduplication index keyed by `seed` or OS entropy.
    pub(super) fn new(seed: Option<(u64, u64)>) -> Self {
        let (k0, k1) = match seed {
            Some(explicit) => explicit,
            None => {
                let mut rng = rand::thread_rng();
                (rng.next_u64(), rng.next_u64())
            }
        };
        Self {
            entries: HashMap::with_hasher(SipHash24Builder { k0, k1 }),
        }
    }

    #[inline]
    pub(super) fn contains(&self, digest: &KeyDigest) -> bool {
        self.entries.contains_key(digest)
    }

    #[inline]
    pub(super) fn lookup_rank(&self, digest: &KeyDigest) -> Option<u32> {
        self.entries.get(digest).copied()
    }

    #[inline]
    pub(super) fn insert(&mut self, digest: KeyDigest, rank_index: u32) {
        self.entries.insert(digest, rank_index);
    }

    #[inline]
    pub(super) fn remove(&mut self, digest: &KeyDigest) {
        self.entries.remove(digest);
    }
}
