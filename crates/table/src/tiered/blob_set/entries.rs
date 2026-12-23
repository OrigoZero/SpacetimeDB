use core::mem;
use std::sync::Arc;

use spacetimedb_data_structures::map::IntMap;
use spacetimedb_memory_usage::MemoryUsage;

use crate::tiered::{blob_set::BlobEntry, map::BlobHashWrapper};

type EntryMap = IntMap<BlobHashWrapper, BlobEntry>;

/// The entry catalog of a [super::BlobSet].
///
/// A map which can be [captured][Self::capture] as a whole in constant time.
/// While a capture exists, changes are kept apart from the captured entries,
/// and they are merged once the capture has been [released][Self::release_captured].
#[derive(Debug, Default)]
pub(super) struct BlobEntries {
    /// The entries, unless some are in `captured`. Then this map is empty.
    map: EntryMap,
    /// Boxed, as only the set of a committed state is ever captured, while each
    /// transaction has a set of its own.
    captured: Option<Box<CapturedEntries>>,
}

#[derive(Debug)]
struct CapturedEntries {
    /// The entries as they were captured.
    base: Arc<EntryMap>,
    /// The current state of every entry that was inserted, mutably borrowed or
    /// removed since. `None` stands for an entry of `base` that was removed.
    changed: IntMap<BlobHashWrapper, Option<BlobEntry>>,
}

impl From<EntryMap> for BlobEntries {
    fn from(map: EntryMap) -> Self {
        Self { map, captured: None }
    }
}

impl BlobEntries {
    #[inline]
    pub fn get(&self, hash: &BlobHashWrapper) -> Option<&BlobEntry> {
        match &self.captured {
            None => self.map.get(hash),
            Some(captured) => match captured.changed.get(hash) {
                Some(changed) => changed.as_ref(),
                None => captured.base.get(hash),
            },
        }
    }

    /// Get a mutable reference to an entry.
    ///
    /// The entry is copied first if it belongs to a capture, which shares the
    /// blob itself.
    #[inline]
    pub fn get_mut(&mut self, hash: &BlobHashWrapper) -> Option<&mut BlobEntry> {
        match &mut self.captured {
            None => self.map.get_mut(hash),
            Some(captured) => {
                let CapturedEntries { base, changed } = &mut **captured;
                if !changed.contains_key(hash) {
                    changed.insert(*hash, Some(base.get(hash)?.clone()));
                }
                changed.get_mut(hash)?.as_mut()
            }
        }
    }

    pub fn insert(&mut self, hash: BlobHashWrapper, entry: BlobEntry) {
        match &mut self.captured {
            None => drop(self.map.insert(hash, entry)),
            Some(captured) => drop(captured.changed.insert(hash, Some(entry))),
        }
    }

    pub fn remove(&mut self, hash: &BlobHashWrapper) {
        match &mut self.captured {
            None => drop(self.map.remove(hash)),
            Some(captured) => {
                if captured.base.contains_key(hash) {
                    captured.changed.insert(*hash, None);
                } else {
                    captured.changed.remove(hash);
                }
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&BlobHashWrapper, &BlobEntry)> {
        let captured = self.captured.iter().flat_map(|captured| {
            let CapturedEntries { base, changed } = &**captured;
            let unchanged = base.iter().filter(|(hash, _)| !changed.contains_key(*hash));
            let changed = changed.iter().filter_map(|(hash, entry)| Some((hash, entry.as_ref()?)));
            unchanged.chain(changed)
        });
        self.map.iter().chain(captured)
    }

    pub fn len(&self) -> usize {
        match &self.captured {
            None => self.map.len(),
            Some(captured) => {
                let CapturedEntries { base, changed } = &**captured;
                changed.iter().fold(base.len(), |len, (hash, entry)| {
                    match (base.contains_key(hash), entry) {
                        (true, None) => len - 1,
                        (false, Some(_)) => len + 1,
                        _ => len,
                    }
                })
            }
        }
    }

    /// Hand out all entries as they are now.
    ///
    /// Takes constant time, provided that an earlier capture was dropped and
    /// [Self::release_captured] was called after that. Otherwise the entries of
    /// the earlier capture are first taken back, or copied if it is still held.
    pub fn capture(&mut self) -> Arc<EntryMap> {
        self.release_captured();
        if let Some(captured) = self.captured.take() {
            self.map = merge((*captured.base).clone(), captured.changed);
        }
        let base = Arc::new(mem::take(&mut self.map));
        self.captured = Some(Box::new(CapturedEntries {
            base: base.clone(),
            changed: IntMap::default(),
        }));
        base
    }

    /// Take back the entries handed out by [Self::capture] if they were dropped
    /// since.
    ///
    /// Takes time linear in the number of entries changed since the capture.
    pub fn release_captured(&mut self) {
        if let Some(captured) = self.captured.take() {
            let CapturedEntries { base, changed } = *captured;
            match Arc::try_unwrap(base) {
                Ok(base) => self.map = merge(base, changed),
                Err(base) => self.captured = Some(Box::new(CapturedEntries { base, changed })),
            }
        }
    }
}

fn merge(mut base: EntryMap, changed: IntMap<BlobHashWrapper, Option<BlobEntry>>) -> EntryMap {
    for (hash, entry) in changed {
        match entry {
            Some(entry) => drop(base.insert(hash, entry)),
            None => drop(base.remove(&hash)),
        }
    }
    base
}

impl MemoryUsage for BlobEntries {
    fn heap_usage(&self) -> usize {
        let Self { map, captured } = self;
        map.heap_usage()
            + captured
                .as_ref()
                .map_or(0, |captured| captured.base.heap_usage() + captured.changed.heap_usage())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use crate::{
        blob_store::BlobHash,
        tiered::{BlobSet, CapturedBlobs, EvictionPolicy},
    };

    type Model = BTreeMap<u8, usize>;

    fn blob(id: u8) -> [u8; 2] {
        [id, 0xb1]
    }

    fn hash(id: u8) -> BlobHash {
        BlobHash::hash_from_bytes(&blob(id))
    }

    fn captured_contents(captured: &CapturedBlobs) -> Vec<(u8, usize)> {
        let mut contents: Vec<_> = captured
            .iter()
            .map(|scanned| {
                let bytes = scanned.data().unwrap();
                let bytes = bytes.as_ref();
                assert_eq!(scanned.hash, BlobHash::hash_from_bytes(bytes));
                assert_eq!(bytes, blob(bytes[0]));
                assert_eq!(scanned.size(), 2);
                (bytes[0], scanned.uses.get())
            })
            .collect();
        contents.sort();
        contents
    }

    #[derive(Clone, Debug)]
    enum Op {
        Insert(u8),
        CloneRef(u8),
        Free(u8),
        Capture,
        DropOldestCapture,
        Release,
    }

    fn op() -> impl Strategy<Value = Op> {
        let id = || 0..8u8;
        prop_oneof![
            4 => id().prop_map(Op::Insert),
            2 => id().prop_map(Op::CloneRef),
            4 => id().prop_map(Op::Free),
            1 => Just(Op::Capture),
            1 => Just(Op::DropOldestCapture),
            1 => Just(Op::Release),
        ]
    }

    proptest! {
        /// The live set behaves as if nothing was ever captured,
        /// and each capture keeps the blobs and counts it was made with.
        #[test]
        fn captures_and_live_set_are_independent(ops in prop::collection::vec(op(), 0..64)) {
            // The policy that pins no blob to memory, as its references can be cloned and freed alike.
            let policy = EvictionPolicy::Disk;
            let mut set = BlobSet::new_for_test();
            let mut model = Model::new();
            let mut captures: Vec<(CapturedBlobs, Model)> = Vec::new();

            for op in ops {
                match op {
                    Op::Insert(id) => {
                        set.insert(policy, &blob(id)).unwrap();
                        *model.entry(id).or_default() += 1;
                    }
                    Op::CloneRef(id) => {
                        let res = set.clone_ref(hash(id).into());
                        prop_assert_eq!(res.is_ok(), model.contains_key(&id));
                        model.entry(id).and_modify(|uses| *uses += 1);
                    }
                    Op::Free(id) => {
                        let res = set.free_ref(hash(id).into(), policy);
                        prop_assert_eq!(res.is_ok(), model.contains_key(&id));
                        if let Some(uses) = model.get_mut(&id) {
                            *uses -= 1;
                        }
                        model.retain(|_, uses| *uses > 0);
                    }
                    Op::Capture => captures.push((set.capture(), model.clone())),
                    Op::DropOldestCapture => drop((!captures.is_empty()).then(|| captures.remove(0))),
                    Op::Release => set.release_captured(),
                }

                let mut keys = set.keys();
                keys.sort_by_key(|key| *key.as_bytes());
                let mut expected: Vec<_> = model.keys().map(|id| hash(*id).into()).collect();
                expected.sort_by_key(|key: &crate::tiered::map::BlobHashWrapper| *key.as_bytes());
                prop_assert_eq!(keys, expected);
                prop_assert_eq!(set.num_blobs(), model.len());
                prop_assert_eq!(set.bytes_used_by_blobs(), 2 * model.values().sum::<usize>() as u64);
                prop_assert_eq!(set.resident_bytes_used_by_blobs(), 34 * model.len() as u64);
                for id in 0..8 {
                    prop_assert_eq!(set.uses(hash(id).into()), model.get(&id).copied());
                    let found = set.get(hash(id).into()).ok();
                    let expected = model.contains_key(&id).then(|| blob(id));
                    prop_assert_eq!(found.as_deref(), expected.as_ref().map(|data| &data[..]));
                }
                for (capture, model) in &captures {
                    prop_assert_eq!(captured_contents(capture), Vec::from_iter(model.clone()));
                }
            }
        }
    }

    #[test]
    fn capture_shares_blobs_and_release_takes_them_back() {
        let set = BlobSet::new_for_test();
        let policy = EvictionPolicy::Never;
        let address = set.insert(policy, &blob(0)).unwrap().as_ptr();
        set.insert(policy, &blob(1)).unwrap();

        let captured = set.capture();
        set.free_ref(hash(1).into(), policy).unwrap();
        let kept = captured.iter().find(|scanned| scanned.hash == hash(0)).unwrap();
        assert_eq!(kept.data().unwrap().as_ref().as_ptr(), address);
        assert_eq!(captured_contents(&captured), [(0, 1), (1, 1)]);

        drop(captured);
        set.release_captured();
        let entries = set.entries.read();
        assert!(entries.captured.is_none());
        assert_eq!(entries.map.len(), 1);
        drop(entries);
        assert_eq!(set.get(hash(0).into()).unwrap().as_ptr(), address);
    }

    #[test]
    fn a_captured_blob_is_not_evicted_before_the_capture_is_released() {
        let set = BlobSet::new_for_test();
        set.insert(EvictionPolicy::Disk, &blob(0)).unwrap();

        let captured = set.capture();
        assert_eq!(set.evict(0).unwrap(), 0);
        assert_eq!(captured_contents(&captured), [(0, 1)]);
        drop(captured);
        set.release_captured();
        assert_eq!(set.evict(0).unwrap(), 2);
        assert_eq!(set.resident_bytes_used_by_blobs(), 0);

        // Once evicted, it is captured from the tiered storage, also after the set has let go of it.
        let captured = set.capture();
        set.free_ref(hash(0).into(), EvictionPolicy::Disk).unwrap();
        assert_eq!(set.num_blobs(), 0);
        assert_eq!(captured_contents(&captured), [(0, 1)]);
    }
}
