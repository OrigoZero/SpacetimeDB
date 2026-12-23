use std::{num::NonZeroUsize, sync::Arc};

use spacetimedb_data_structures::map::IntMap;

use crate::{
    blob_store::BlobHash,
    tiered::{blob_set::BlobEntry, map::BlobHashWrapper, BlobHandle, ObjectBytes, ObjectStoreError, TieredStorage},
};

pub struct ScannedBlob<'a> {
    pub hash: BlobHash,
    pub uses: NonZeroUsize,
    entry: &'a BlobEntry,
    storage: &'a TieredStorage,
}

impl<'a> ScannedBlob<'a> {
    /// Returns `None` if the entry has no uses.
    fn new(hash: BlobHashWrapper, entry: &'a BlobEntry, storage: &'a TieredStorage) -> Option<Self> {
        Some(Self {
            hash: hash.into(),
            uses: NonZeroUsize::new(entry.uses())?,
            entry,
            storage,
        })
    }

    /// The bytes of the blob.
    ///
    /// The memory of a resident blob is not touched before this is called.
    pub fn data(&self) -> Result<impl AsRef<[u8]> + use<'a>, ObjectStoreError> {
        match self.entry {
            BlobEntry::Resident { blob, .. } => Ok(ScannedBlobData::Resident(blob)),
            BlobEntry::NonResident { .. } => Ok(ScannedBlobData::Stored(self.storage.read(self.hash.into())?)),
        }
    }

    pub fn size(&self) -> u64 {
        self.entry.size()
    }
}

enum ScannedBlobData<'a> {
    Resident(&'a BlobHandle),
    Stored(ObjectBytes),
}

impl AsRef<[u8]> for ScannedBlobData<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Resident(bytes) => bytes,
            Self::Stored(bytes) => bytes,
        }
    }
}

/// The blobs of a set as they were when [BlobSet::capture] was called.
///
/// The set can be used and changed while this exists. Iteration yields the bytes
/// of resident blobs, and loads non-resident blobs from storage when requested.
/// Loading non-resident blobs is **not** subject to budget accounting.
///
/// [BlobSet::capture]: super::BlobSet::capture
pub struct CapturedBlobs {
    entries: Arc<IntMap<BlobHashWrapper, BlobEntry>>,
    storage: Arc<TieredStorage>,
}

impl CapturedBlobs {
    pub(super) const fn new(entries: Arc<IntMap<BlobHashWrapper, BlobEntry>>, storage: Arc<TieredStorage>) -> Self {
        Self { entries, storage }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = ScannedBlob<'_>> {
        self.entries
            .iter()
            .filter_map(|(&hash, entry)| ScannedBlob::new(hash, entry, &self.storage))
    }
}
