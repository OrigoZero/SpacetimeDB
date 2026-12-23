//! Provides the interface [`BlobStore`] that tables use to talk to
//! a blob store engine for large var-len objects.
//!
//! These blob objects are referred to by their [`BlobHash`],
//! which is currently defined through BLAKE3 on the bytes of the blob object.
//!
//! Two simple implementations are provided,
//! primarily for tests and benchmarking.
//! - [`NullBlobStore`], a blob store that always panics.
//!   Used when ensuring that the blob store is unreachable in a scenario.
//! - [`HashMapBlobStore`], a blob store backed by a `HashMap` that refcounts blob objects.
//!   It is not optimize and is mainly intended for testing purposes.

use blake3::hash;
use core::{convert::Infallible, mem};
use spacetimedb_data_structures::map::{hash_map::Entry, HashMap};
use spacetimedb_lib::{de::Deserialize, ser::Serialize};
use spacetimedb_memory_usage::MemoryUsage;
use std::sync::Arc;

/// The content address of a blob-stored object.
#[derive(Eq, PartialEq, PartialOrd, Ord, Clone, Copy, Hash, Debug, Serialize, Deserialize)]
pub struct BlobHash {
    /// The hash of the blob-stored object.
    ///
    /// Uses BLAKE3 which fits in 32 bytes.
    pub data: [u8; BlobHash::SIZE],
}

impl MemoryUsage for BlobHash {}

impl BlobHash {
    /// The size of the hash function's output in bytes.
    pub const SIZE: usize = 32;

    /// Returns the blob hash for `bytes`.
    pub fn hash_from_bytes(bytes: &[u8]) -> Self {
        let data = hash(bytes).into();
        Self { data }
    }
}

impl TryFrom<&[u8]> for BlobHash {
    type Error = ();

    fn try_from(data: &[u8]) -> Result<Self, Self::Error> {
        let data: [u8; Self::SIZE] = data.try_into().map_err(drop)?;
        Ok(Self { data })
    }
}

/// An error that signifies that a [`BlobHash`] wasn't associated with a large blob object.
#[derive(Debug)]
pub struct NoSuchBlobError;

/// Iterator returned by [`BlobStore::iter_blobs`].
///
/// Each element is a tuple `(hash, uses, data)`,
/// where `hash` is a blob's content-addressed [`BlobHash`],
/// `uses` is the number of references to that blob,
/// and `data` is the data itself.
pub type BlobsIter<'a> = Box<dyn Iterator<Item = (&'a BlobHash, usize, &'a [u8])> + 'a>;

/// The interface that tables use to talk to the blob store engine for large var-len objects.
///
/// These blob objects are referred to by their [`BlobHash`],
/// which is currently defined through BLAKE3 on the bytes of the blob object.
pub trait BlobStore: Sync {
    /// Mark the `hash` as used.
    ///
    /// This is a more efficient way of doing:
    /// ```ignore
    /// let bytes = self.retrieve_blob(&hash);
    /// let _ = self.insert_blob(&bytes);
    /// ```
    fn clone_blob(&mut self, hash: &BlobHash) -> Result<(), NoSuchBlobError>;

    /// Insert `bytes` into the blob store.
    ///
    /// Returns the content address of `bytes` a `BlobHash`
    /// which can be used in [`retrieve_blob`] to fetch it.
    fn insert_blob(&mut self, bytes: &[u8]) -> BlobHash;

    /// Insert `hash` referring to `bytes` and mark its refcount as `uses`.
    ///
    /// Used when restoring from a snapshot.
    fn insert_with_uses(&mut self, hash: &BlobHash, uses: usize, bytes: Box<[u8]>);

    /// Returns the bytes stored at the content address `hash`.
    fn retrieve_blob(&self, hash: &BlobHash) -> Result<&[u8], NoSuchBlobError>;

    /// Marks the `hash` as unused.
    ///
    /// Depending on the strategy employed by the blob store,
    /// this might not actually free the data,
    /// but rather just decrement a reference count.
    fn free_blob(&mut self, hash: &BlobHash) -> Result<(), NoSuchBlobError>;

    /// Iterate over all blobs present in the blob store.
    ///
    /// Each element is a tuple `(hash, uses, data)`,
    /// where `hash` is a blob's content-addressed [`BlobHash`],
    /// `uses` is the number of references to that blob,
    /// and `data` is the data itself.
    ///
    /// Used when capturing a snapshot.
    fn iter_blobs(&self) -> BlobsIter<'_>;

    /// Returns the amount of memory in bytes used by blobs in this `BlobStore`.
    ///
    /// Duplicate blobs are counted a number of times equal to their refcount.
    /// This is in order to preserve the property that inserting a large blob
    /// causes this quantity to increase by that blob's size,
    /// and deleting a large blob causes it to decrease the same amount.
    fn bytes_used_by_blobs(&self) -> u64 {
        self.iter_blobs()
            .map(|(_, uses, data)| data.len() as u64 * uses as u64)
            .sum()
    }

    /// Returns the number of blobs, or more precisely, blob-usages, recorded in this `BlobStore`.
    ///
    /// Duplicate blobs are counted a number of times equal to their refcount.
    /// This is in order to preserve the property that inserting a large blob
    /// causes this quantity to increase by 1, and deleting a large blob causes it to decrease by 1.
    fn num_blobs(&self) -> u64 {
        self.iter_blobs().map(|(_, uses, _)| uses as u64).sum()
    }
}

/// A blob store that panics on all operations.
/// Used for tests when you want to ensure that the blob store isn't used.
#[derive(Default)]
pub struct NullBlobStore;

impl BlobStore for NullBlobStore {
    fn clone_blob(&mut self, _hash: &BlobHash) -> Result<(), NoSuchBlobError> {
        unimplemented!("NullBlobStore doesn't do anything")
    }

    fn insert_blob(&mut self, _bytes: &[u8]) -> BlobHash {
        unimplemented!("NullBlobStore doesn't do anything")
    }

    fn insert_with_uses(&mut self, _hash: &BlobHash, _uses: usize, _bytes: Box<[u8]>) {
        unimplemented!("NullBlobStore doesn't do anything")
    }

    fn retrieve_blob(&self, _hash: &BlobHash) -> Result<&[u8], NoSuchBlobError> {
        unimplemented!("NullBlobStore doesn't do anything")
    }

    fn free_blob(&mut self, _hash: &BlobHash) -> Result<(), NoSuchBlobError> {
        unimplemented!("NullBlobStore doesn't do anything")
    }

    fn iter_blobs(&self) -> BlobsIter<'_> {
        unimplemented!("NullBlobStore doesn't do anything")
    }
}

/// A blob store that is backed by a hash map with a reference counted value.
#[derive(Default, Debug)]
pub struct HashMapBlobStore {
    /// The blobs in this store, except those in `captured`.
    map: BlobMap,
    /// The blobs last handed to a [`CapturedBlobs`],
    /// with the changes made to their reference counts since.
    ///
    /// Boxed, as only the store of a committed state is ever captured,
    /// while each transaction has a store of its own.
    captured: Option<Box<CapturedMap>>,
}

type BlobMap = HashMap<BlobHash, BlobObject>;

/// The part of a [`HashMapBlobStore`] that is shared with a [`CapturedBlobs`].
///
/// A blob's bytes never change, so the live side only has to keep its reference counts apart.
#[derive(Debug)]
struct CapturedMap {
    /// The blobs and reference counts as they were captured.
    base: Arc<BlobMap>,
    /// The current reference counts of the blobs in `base` for which the count changed.
    /// A count of zero means that the blob is no longer in the store.
    uses: HashMap<BlobHash, usize>,
}

impl CapturedMap {
    /// Returns the current reference count of the blob `hash`, or `None` if it was not captured.
    fn uses(&self, hash: &BlobHash) -> Option<usize> {
        let captured = self.base.get(hash)?.uses;
        Some(self.uses.get(hash).copied().unwrap_or(captured))
    }

    /// Changes the reference count of the blob `hash` to `f(count)`,
    /// or returns `None` without calling `f` if the blob was not captured.
    fn update_uses<E>(&mut self, hash: &BlobHash, f: impl FnOnce(usize) -> Result<usize, E>) -> Option<Result<(), E>> {
        let uses = self.uses(hash)?;
        Some(f(uses).map(|uses| {
            self.uses.insert(*hash, uses);
        }))
    }
}

/// The blobs of a [`HashMapBlobStore`] as they were when [`HashMapBlobStore::capture`] was called.
///
/// A blob freed by the live store while this exists stays in memory
/// until this has been dropped and [`HashMapBlobStore::release_captured`] was called.
pub struct CapturedBlobs {
    map: Arc<BlobMap>,
}

impl CapturedBlobs {
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Iterates over the captured blobs, like [`BlobStore::iter_blobs`].
    pub fn iter(&self) -> BlobsIter<'_> {
        Box::new(iter_blob_map(&self.map))
    }
}

fn iter_blob_map(map: &BlobMap) -> impl Iterator<Item = (&BlobHash, usize, &[u8])> {
    map.iter().map(|(hash, obj)| (hash, obj.uses, &obj.blob[..]))
}

impl PartialEq for HashMapBlobStore {
    fn eq(&self, other: &Self) -> bool {
        self.iter_blobs().count() == other.iter_blobs().count()
            && self
                .iter_blobs()
                .all(|(hash, uses, _)| other.uses(hash).is_some_and(|other| other == uses))
    }
}

impl Eq for HashMapBlobStore {}

impl MemoryUsage for HashMapBlobStore {
    fn heap_usage(&self) -> usize {
        let Self { map, captured } = self;
        let captured = captured.as_ref();
        map.heap_usage() + captured.map_or(0, |c| c.base.heap_usage() + c.uses.heap_usage())
    }
}

/// A blob object including a reference count and the data.
#[derive(Clone, PartialEq, Eq, Debug)]
struct BlobObject {
    /// Reference count of the blob.
    uses: usize,
    /// The blob data.
    blob: Box<[u8]>,
}

impl MemoryUsage for BlobObject {
    fn heap_usage(&self) -> usize {
        let Self { uses, blob } = self;
        uses.heap_usage() + blob.heap_usage()
    }
}

impl BlobStore for HashMapBlobStore {
    fn clone_blob(&mut self, hash: &BlobHash) -> Result<(), NoSuchBlobError> {
        if let Some(res) = self.update_captured_uses(hash, |uses| match uses {
            0 => Err(NoSuchBlobError),
            uses => Ok(uses + 1),
        }) {
            return res;
        }
        self.map.get_mut(hash).ok_or(NoSuchBlobError)?.uses += 1;
        Ok(())
    }

    fn insert_blob(&mut self, bytes: &[u8]) -> BlobHash {
        let hash = BlobHash::hash_from_bytes(bytes);
        self.add_uses(hash, 1, || bytes.into());
        hash
    }

    fn insert_with_uses(&mut self, hash: &BlobHash, uses: usize, bytes: Box<[u8]>) {
        debug_assert_eq!(hash, &BlobHash::hash_from_bytes(&bytes));
        self.add_uses(*hash, uses, || bytes);
    }

    fn retrieve_blob(&self, hash: &BlobHash) -> Result<&[u8], NoSuchBlobError> {
        if let Some(captured) = &self.captured
            && let Some(obj) = captured.base.get(hash)
        {
            return match captured.uses.get(hash) {
                Some(0) => Err(NoSuchBlobError),
                _ => Ok(&obj.blob),
            };
        }
        self.map.get(hash).map(|obj| &*obj.blob).ok_or(NoSuchBlobError)
    }

    fn free_blob(&mut self, hash: &BlobHash) -> Result<(), NoSuchBlobError> {
        if let Some(res) = self.update_captured_uses(hash, |uses| uses.checked_sub(1).ok_or(NoSuchBlobError)) {
            return res;
        }
        match self.map.entry(*hash) {
            Entry::Vacant(_) => return Err(NoSuchBlobError),
            Entry::Occupied(entry) if entry.get().uses == 1 => drop(entry.remove()),
            Entry::Occupied(mut entry) => entry.get_mut().uses -= 1,
        }
        Ok(())
    }

    fn iter_blobs(&self) -> BlobsIter<'_> {
        let live = iter_blob_map(&self.map);
        let Some(captured) = &self.captured else {
            return Box::new(live);
        };
        let captured = iter_blob_map(&captured.base).filter_map(|(hash, uses, blob)| {
            let uses = captured.uses.get(hash).copied().unwrap_or(uses);
            (uses > 0).then_some((hash, uses, blob))
        });
        Box::new(captured.chain(live))
    }
}

impl HashMapBlobStore {
    /// Returns the reference count of the blob `hash`, if it is in the store.
    fn uses(&self, hash: &BlobHash) -> Option<usize> {
        match self.captured.as_ref().and_then(|captured| captured.uses(hash)) {
            Some(uses) => Some(uses).filter(|uses| *uses > 0),
            None => self.map.get(hash).map(|obj| obj.uses),
        }
    }

    fn update_captured_uses<E>(
        &mut self,
        hash: &BlobHash,
        f: impl FnOnce(usize) -> Result<usize, E>,
    ) -> Option<Result<(), E>> {
        self.captured.as_mut()?.update_uses(hash, f)
    }

    /// Adds `uses` to the reference count of the blob `hash`, inserting the blob if it is not in the store.
    fn add_uses(&mut self, hash: BlobHash, uses: usize, blob: impl FnOnce() -> Box<[u8]>) {
        if self
            .update_captured_uses(&hash, |old| Ok::<_, Infallible>(old + uses))
            .is_some()
        {
            return;
        }
        self.map
            .entry(hash)
            .and_modify(|v| v.uses += uses)
            .or_insert_with(|| BlobObject { blob: blob(), uses });
    }

    /// Captures all blobs as they are now, sharing them with the returned [`CapturedBlobs`].
    ///
    /// Takes constant time, provided that an earlier capture was dropped
    /// and [`Self::release_captured`] was called after that.
    /// Otherwise the blobs of the earlier capture are first taken back, or copied if it is still held.
    pub fn capture(&mut self) -> CapturedBlobs {
        self.release_captured();
        self.copy_captured();
        let map = Arc::new(mem::take(&mut self.map));
        self.captured = Some(Box::new(CapturedMap {
            base: map.clone(),
            uses: HashMap::default(),
        }));
        CapturedBlobs { map }
    }

    /// Takes back the blobs shared by [`Self::capture`] if the [`CapturedBlobs`] was dropped,
    /// and drops the ones that were freed in the meantime.
    ///
    /// Takes time linear in the number of blobs inserted, cloned or freed since the capture.
    pub fn release_captured(&mut self) {
        if let Some(captured) = self.captured.take() {
            let CapturedMap { base, uses } = *captured;
            match Arc::try_unwrap(base) {
                Ok(base) => self.merge_captured(base, uses),
                Err(base) => self.captured = Some(Box::new(CapturedMap { base, uses })),
            }
        }
    }

    /// Replaces the blobs shared with a [`CapturedBlobs`], if any, by copies.
    fn copy_captured(&mut self) {
        if let Some(captured) = self.captured.take() {
            let CapturedMap { base, uses } = *captured;
            self.merge_captured((*base).clone(), uses);
        }
    }

    /// Merges the once captured `base`, with its reference counts updated by `uses`, and `self.map`.
    fn merge_captured(&mut self, mut base: BlobMap, uses: HashMap<BlobHash, usize>) {
        for (hash, uses) in uses {
            match uses {
                0 => drop(base.remove(&hash)),
                uses => base.get_mut(&hash).expect("the blob was captured").uses = uses,
            }
        }
        base.extend(self.map.drain());
        self.map = base;
    }

    /// Merge `src_bs` into `self`.
    pub fn merge_from(&mut self, mut src_bs: Self) {
        src_bs.release_captured();
        src_bs.copy_captured();
        for (hash, obj) in src_bs.map {
            self.add_uses(hash, obj.uses, || obj.blob);
        }
    }
}

#[cfg(test)]
impl HashMapBlobStore {
    /// Returns a map relating blob hashes to the usage count in this blob store.
    pub fn usage_counter(&self) -> HashMap<BlobHash, usize> {
        self.iter_blobs().map(|(hash, uses, _)| (*hash, uses)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    type Model = BTreeMap<u8, usize>;

    fn blob(id: u8) -> [u8; 2] {
        [id, 0xb1]
    }

    fn contents<'a>(blobs: impl Iterator<Item = (&'a BlobHash, usize, &'a [u8])>) -> Vec<(u8, usize)> {
        let mut contents: Vec<_> = blobs
            .map(|(hash, uses, bytes)| {
                assert_eq!(*hash, BlobHash::hash_from_bytes(bytes));
                assert_eq!(bytes, blob(bytes[0]));
                (bytes[0], uses)
            })
            .collect();
        contents.sort();
        contents
    }

    #[derive(Clone, Debug)]
    enum Op {
        Insert(u8),
        Clone(u8),
        Free(u8),
        Capture,
        DropOldestCapture,
        Release,
    }

    fn op() -> impl Strategy<Value = Op> {
        let id = || 0..8u8;
        prop_oneof![
            4 => id().prop_map(Op::Insert),
            2 => id().prop_map(Op::Clone),
            4 => id().prop_map(Op::Free),
            1 => Just(Op::Capture),
            1 => Just(Op::DropOldestCapture),
            1 => Just(Op::Release),
        ]
    }

    proptest! {
        /// The live store behaves as if nothing was ever captured,
        /// and each capture keeps the blobs and counts it was made with.
        #[test]
        fn captures_and_live_store_are_independent(ops in prop::collection::vec(op(), 0..64)) {
            let mut store = HashMapBlobStore::default();
            let mut model = Model::new();
            let mut captures: Vec<(CapturedBlobs, Model)> = Vec::new();

            for op in ops {
                match op {
                    Op::Insert(id) => {
                        store.insert_blob(&blob(id));
                        *model.entry(id).or_default() += 1;
                    }
                    Op::Clone(id) => {
                        let res = store.clone_blob(&BlobHash::hash_from_bytes(&blob(id)));
                        prop_assert_eq!(res.is_ok(), model.contains_key(&id));
                        model.entry(id).and_modify(|uses| *uses += 1);
                    }
                    Op::Free(id) => {
                        let res = store.free_blob(&BlobHash::hash_from_bytes(&blob(id)));
                        prop_assert_eq!(res.is_ok(), model.contains_key(&id));
                        if let Some(uses) = model.get_mut(&id) {
                            *uses -= 1;
                        }
                        model.retain(|_, uses| *uses > 0);
                    }
                    Op::Capture => captures.push((store.capture(), model.clone())),
                    Op::DropOldestCapture => drop((!captures.is_empty()).then(|| captures.remove(0))),
                    Op::Release => store.release_captured(),
                }

                prop_assert_eq!(contents(store.iter_blobs()), Vec::from_iter(model.clone()));
                for id in 0..8 {
                    let found = store.retrieve_blob(&BlobHash::hash_from_bytes(&blob(id))).ok();
                    prop_assert_eq!(found.is_some(), model.contains_key(&id));
                    prop_assert!(found.is_none_or(|bytes| bytes == blob(id)));
                }
                for (capture, model) in &captures {
                    prop_assert_eq!(contents(capture.iter()), Vec::from_iter(model.clone()));
                }
            }
        }
    }

    #[test]
    fn capture_shares_blobs_and_release_takes_them_back() {
        let mut store = HashMapBlobStore::default();
        let kept = store.insert_blob(&blob(0));
        let freed = store.insert_blob(&blob(1));
        let address = store.retrieve_blob(&kept).unwrap().as_ptr();

        let captured = store.capture();
        store.free_blob(&freed).unwrap();
        let captured_address = captured.iter().find(|(hash, ..)| **hash == kept).unwrap().2.as_ptr();
        assert_eq!(captured_address, address);

        drop(captured);
        store.release_captured();
        assert!(store.captured.is_none());
        assert_eq!(store.map.len(), 1);
        assert_eq!(store.retrieve_blob(&kept).unwrap().as_ptr(), address);
    }
}
