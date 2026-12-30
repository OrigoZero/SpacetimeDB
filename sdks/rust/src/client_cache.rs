//! The client cache, which stores a read-only replica of a subset of a remote database.
//!
//! This module is internal, and may incompatibly change without warning.

use crate::callbacks::CallbackId;
use crate::db_connection::{debug_log, PendingMutation, SharedCell};
use crate::spacetime_module::{InModule, SpacetimeModule, TableUpdate, WithBsatn};
use anymap3::Map;
use bytes::Bytes;
use core::hash::Hash;
use futures_channel::mpsc;
use spacetimedb_data_structures::map::{hash_map::Entry, HashCollectionExt, HashMap};
use spacetimedb_lib::{bsatn, de::DeserializeOwned};
use std::any::Any;
use std::fmt::Debug;
use std::fs::File;
use std::io::Write;
use std::marker::PhantomData;
use std::sync::Arc;

/// Told as an update is applied to a client cache: `true` once the cache's
/// lock is taken, `false` as it is about to be let go. A read of the cache's
/// tables on another thread waits for that lock meanwhile, so a caller that
/// measures its threads' waits marks the stretch with it.
static APPLY_OBSERVER: std::sync::OnceLock<fn(bool)> = std::sync::OnceLock::new();

/// Have `observer` told as each update is applied to a client cache of the
/// process, under the cache's lock: `true` once it is taken, `false` as it is
/// about to be let go, on the thread applying the update. The first observer
/// set stays; answers whether this one was set.
pub fn set_apply_observer(observer: fn(bool)) -> bool {
    APPLY_OBSERVER.set(observer).is_ok()
}

/// Tell the observer ([`set_apply_observer`]) that the applying thread holds
/// the cache's lock (`true`) or is about to let it go (`false`).
pub(crate) fn observe_apply(holding: bool) {
    if let Some(observer) = APPLY_OBSERVER.get() {
        observer(holding);
    }
}

/// What each table's cache of the process holds, in bytes, by table name, as
/// the last diff applied to it left it ([`TableCache::held_bytes`]).
static HELD_BY_TABLE: std::sync::Mutex<Vec<(&'static str, u64)>> = std::sync::Mutex::new(Vec::new());

/// What each table's cache of the process holds, in bytes, by table name: its
/// rows' bytes and their decoded values (counted at their bytes' length), the
/// slots holding them, and each unique index's reference to every row.
pub fn held_by_table() -> Vec<(&'static str, u64)> {
    HELD_BY_TABLE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

fn publish_held(table_name: &'static str, held: u64) {
    let mut tables = HELD_BY_TABLE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    match tables.iter_mut().find(|(name, _)| *name == table_name) {
        Some(entry) => entry.1 = held,
        None => tables.push((table_name, held)),
    }
}

/// Where a table's rows stand when they do not stand in memory: bytes by a
/// text key, kept in the order of the keys.
///
/// A store answers for what it was given. One that loses a value answers as if
/// the row were not there, and the cache then no longer mirrors the server,
/// which ends the connection.
pub trait RowStore: Send + Sync {
    fn get(&self, key: &str) -> Option<Vec<u8>>;
    fn put(&mut self, key: &str, value: &[u8]);
    fn remove(&mut self, key: &str);
    /// Hand `each` every value whose key comes after `after`, with its key, in
    /// key order, until it answers `false`.
    fn each_after(&self, after: Option<&str>, each: &mut dyn FnMut(&str, &[u8]) -> bool);
    /// The store as it stands now, which later changes do not reach.
    fn snapshot(&self) -> Box<dyn RowStore>;
    /// What the store holds in memory, in bytes.
    fn held_bytes(&self) -> u64;
}

/// Answers the store a table's rows go to, or `None` for a table whose rows
/// stay in memory.
type RowStoreFor = fn(&'static str) -> Option<Box<dyn RowStore>>;

static ROW_STORE: std::sync::OnceLock<RowStoreFor> = std::sync::OnceLock::new();

/// Have `store_for` say, by table name, which tables of the process keep their
/// rows in a store of the caller's. It is asked as a connection registers its
/// tables, and what it answers holds for a table with one unique column, which
/// its rows are kept by; every other table keeps its rows in memory. The first
/// one set stays; answers whether this one was set.
pub fn set_row_store(store_for: RowStoreFor) -> bool {
    ROW_STORE.set(store_for).is_ok()
}

/// The rows of a table in a [`RowStore`], by the table's unique column.
///
/// A key's value is every row the server holds under it with how many queries
/// each is live for. That is one row, but for the moment inside an update when
/// the row's next version is in and the one before is not out yet.
struct StoredRows<Row> {
    store: Box<dyn RowStore>,
    column: &'static str,
    key_of: Box<dyn Fn(&Row) -> String + Send + Sync>,
    key_of_column: Box<dyn Fn(&dyn Any) -> String + Send + Sync>,
    decode: fn(&[u8]) -> Option<Row>,
    /// How many rows it holds.
    len: usize,
}

/// The rows a store's value holds: each one's reference count and its bytes.
fn stored_versions(mut value: &[u8]) -> Vec<(u32, &[u8])> {
    let mut versions = Vec::new();
    while let Some((head, rest)) = value.split_first_chunk::<8>() {
        let count = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
        let len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
        let Some((row, rest)) = rest.split_at_checked(len) else {
            break;
        };
        versions.push((count, row));
        value = rest;
    }
    versions
}

/// The value [`stored_versions`] reads `versions` from.
fn stored_value(versions: &[(u32, &[u8])]) -> Vec<u8> {
    let mut value = Vec::with_capacity(versions.iter().map(|(_, row)| row.len() + 8).sum());
    for (count, row) in versions {
        value.extend_from_slice(&count.to_le_bytes());
        value.extend_from_slice(&(row.len() as u32).to_le_bytes());
        value.extend_from_slice(row);
    }
    value
}

impl<Row> StoredRows<Row> {
    fn find(&self, key: &str) -> Option<Row> {
        let value = self.store.get(key)?;
        stored_versions(&value).last().and_then(|(_, row)| (self.decode)(row))
    }

    fn write(&mut self, key: &str, versions: &[(u32, &[u8])]) {
        if versions.is_empty() {
            self.store.remove(key);
        } else {
            self.store.put(key, &stored_value(versions));
        }
    }

    /// Every row as the store stands now.
    fn rows(&self) -> StoredIter<Row> {
        StoredIter {
            store: self.store.snapshot(),
            decode: self.decode,
            after: None,
            page: Vec::new().into_iter(),
        }
    }
}

/// How many keys [`StoredIter`] reads at once.
const STORED_PAGE: usize = 256;

/// The rows of a store, a page in memory at a time.
struct StoredIter<Row> {
    store: Box<dyn RowStore>,
    decode: fn(&[u8]) -> Option<Row>,
    after: Option<String>,
    page: std::vec::IntoIter<Row>,
}

impl<Row> Iterator for StoredIter<Row> {
    type Item = Row;

    fn next(&mut self) -> Option<Row> {
        loop {
            if let Some(row) = self.page.next() {
                return Some(row);
            }
            let (mut rows, mut keys, mut last) = (Vec::new(), 0, None);
            self.store.each_after(self.after.as_deref(), &mut |key, value| {
                rows.extend(
                    stored_versions(value)
                        .into_iter()
                        .filter_map(|(_, row)| (self.decode)(row)),
                );
                keys += 1;
                if keys == STORED_PAGE {
                    last = Some(key.to_owned());
                }
                keys < STORED_PAGE
            });
            if keys == 0 {
                return None;
            }
            self.page = rows.into_iter();
            match last {
                Some(last) => self.after = Some(last),
                // The page was the last one.
                None => {
                    self.store = Box::new(NoRows);
                }
            }
        }
    }
}

/// A store with nothing in it.
struct NoRows;

impl RowStore for NoRows {
    fn get(&self, _: &str) -> Option<Vec<u8>> {
        None
    }
    fn put(&mut self, _: &str, _: &[u8]) {}
    fn remove(&mut self, _: &str) {}
    fn each_after(&self, _: Option<&str>, _: &mut dyn FnMut(&str, &[u8]) -> bool) {}
    fn snapshot(&self) -> Box<dyn RowStore> {
        Box::new(NoRows)
    }
    fn held_bytes(&self) -> u64 {
        0
    }
}

/// A local mirror of the subscribed rows of one table in the database.
pub struct TableCache<Row> {
    /// A map of row-bytes to rows.
    ///
    /// The keys are BSATN-serialized representations of the values.
    /// Storing both the bytes and the deserialized rows allows us to have a `HashMap`
    /// even when `Row` is not `Hash + Eq`, e.g. for row types which contain floats.
    /// We also suspect that hashing and equality comparisons for byte arrays
    /// are more efficient than for domain types,
    /// as they can be implemented directly via SIMD without skipping padding
    /// or branching on enum variants.
    pub(crate) entries: HashMap<Bytes, RowEntry<Row>>,

    /// Each of the unique indices on this table.
    ///
    /// The values of this map will all be instances of `UniqueIndexImpl`.
    /// The boxing and `dyn` dispatch is necessary to erase the type of the indexed column.
    ///
    /// Entries are added to this map during [`crate::DbConnectionBuilder::build`],
    /// via a `register_table` function autogenerated for each table.
    pub(crate) unique_indices: HashMap<&'static str, Box<dyn UniqueIndexDyn<Row = Row>>>,

    /// Clone of the [`crate::db_connection::DbContextImpl::extra_logging`].
    extra_logging: Option<SharedCell<File>>,

    /// What the rows hold ([`Self::held_bytes`]).
    held: u64,

    /// The store the rows are to stand in, until the unique column they are
    /// kept by is known.
    store: Option<Box<dyn RowStore>>,

    /// The rows, where they stand in a store: `entries` and the unique indices
    /// then hold none.
    stored: Option<StoredRows<Row>>,
}

/// Stores an entry of the typed row value together with its ref count in the table cache.
pub(crate) struct RowEntry<Row> {
    /// The typed row value, interpreted from raw BSATN bytes. Each unique
    /// index of the table holds the same allocation.
    row: Arc<Row>,

    /// The reference count of `row`
    /// keeping track of how many queries where `row` is live for the same table.
    ///
    /// The count may be more than 1 if there are overlapping queries in a subscription set.
    /// For example, assuming you are using SpacetimeDB to run a library, given:
    /// ```sql,ignore
    /// to_cull = SELECT * FROM book WHERE book.condition < OKAY;
    /// fantasy = SELECT * FROM book WHERE book.genre = "fantasy";
    /// ```
    /// The query `to_cull` may intersect with `fantasy`, leaving us with e.g., a `ref_count = 2`.
    ///
    /// This is stored as a `u32` as exceeding `u32::MAX` won't happen.
    /// We could probably get away with `u16`, but playing it a bit safe here.
    ref_count: u32,
}

// Can't derive this because the `Row` generic messes us up.
impl<Row> TableCache<Row> {
    fn new(extra_logging: Option<SharedCell<File>>, store: Option<Box<dyn RowStore>>) -> Self {
        Self {
            entries: Default::default(),
            unique_indices: Default::default(),
            extra_logging,
            held: 0,
            store,
            stored: None,
        }
    }

    /// What the rows hold, in bytes: each row's bytes and its decoded value
    /// (counted at its bytes' length, which is what its strings and arrays
    /// hold), the slot holding them, and each unique index's reference to the row.
    pub fn held_bytes(&self) -> u64 {
        self.stored
            .as_ref()
            .map_or(self.held, |stored| stored.store.held_bytes())
    }

    /// How many rows it holds.
    fn len(&self) -> usize {
        self.stored.as_ref().map_or(self.entries.len(), |stored| stored.len)
    }

    /// Every row as the table stands now, which later changes do not reach:
    /// a reference to each, copied as the iterator reaches it.
    fn rows(&self) -> impl Iterator<Item = Row> + use<Row>
    where
        Row: Clone,
    {
        let held: Vec<Arc<Row>> = self.entries.values().map(|e| Arc::clone(&e.row)).collect();
        let stored = self.stored.as_ref().map(StoredRows::rows);
        held.into_iter()
            .map(Arc::unwrap_or_clone)
            .chain(stored.into_iter().flatten())
    }

    /// What one row of `bsatn_len` bytes holds in this cache.
    fn row_bytes(&self, bsatn_len: usize) -> u64 {
        let counts = 2 * std::mem::size_of::<usize>();
        let entry = 2 * bsatn_len
            + std::mem::size_of::<Bytes>()
            + std::mem::size_of::<RowEntry<Row>>()
            + std::mem::size_of::<Row>()
            + counts
            + 1;
        let per_index = 2 * std::mem::size_of::<Arc<Row>>() + 1;
        (entry + self.unique_indices.len() * per_index) as u64
    }
}

type RowEventMap<'r, Row> = HashMap<&'r [u8], &'r Row>;

/// The diff result of applying [`TableUpdate`] to a [`TableCache`].
///
/// Initially on construction via [`ClientCache::apply_diff_to_table`],
/// the list of updates (`update_deletes.zip(update_inserts)`) is empty
/// and must be populated by using [`TableAppliedDiff::with_updates_by_pk`]
/// by passing a projection from rows to the primary key of the table.
///
/// The set `deletes` is disjoint with `update_deletes`
/// and the set `inserts` with `update_inserts`.
/// When the latter sets are populated, they are *moved* from the former.
pub struct TableAppliedDiff<'r, Row> {
    /// The unique set of semantic deletes ("evictions") from the client cache.
    deletes: RowEventMap<'r, Row>,
    /// The unique set of semantic inserts from the client cache.
    inserts: RowEventMap<'r, Row>,
    /// The delete part of the unique set of semantic updates from the client cache.
    /// For every element in this list there is a corresponding one in `update_inserts`.
    update_deletes: Vec<&'r Row>,
    /// The insert part of the unique set of semantic updates from the client cache.
    /// For every element in this list there is a corresponding one in `update_deletes`.
    update_inserts: Vec<&'r Row>,
}

impl<Row> Default for TableAppliedDiff<'_, Row> {
    fn default() -> Self {
        Self {
            deletes: <_>::default(),
            inserts: <_>::default(),
            update_deletes: <_>::default(),
            update_inserts: <_>::default(),
        }
    }
}

impl<'r, Row> TableAppliedDiff<'r, Row> {
    /// For event tables: construct a `TableAppliedDiff` with just inserts,
    /// without touching the client cache.
    /// Each insert will fire `on_insert` callbacks.
    pub(crate) fn from_event_inserts(inserts: &'r [WithBsatn<Row>]) -> Self {
        let insert_map = inserts.iter().map(|wb| (wb.bsatn.as_ref(), &wb.row)).collect();
        Self {
            inserts: insert_map,
            deletes: Default::default(),
            update_deletes: Vec::new(),
            update_inserts: Vec::new(),
        }
    }

    /// Returns the applied diff restructured
    /// with row updates where deletes and inserts are found according to `derive_pk`.
    pub fn with_updates_by_pk<Pk: Eq + Hash>(mut self, derive_pk: impl Fn(&Row) -> &Pk) -> Self {
        self.derive_updates(derive_pk);
        self
    }

    /// Given this applied diff and a function `derive_pk` to extract the primary key,
    /// this restructures the diff such that row updates are found.
    fn derive_updates<Pk: Eq + Hash>(&mut self, derive_pk: impl Fn(&Row) -> &Pk) {
        if self.deletes.is_empty() {
            return;
        }

        // Compute the PK -> Row map for deletes.
        let mut delete_pks = HashMap::with_capacity(self.deletes.len());
        for (&bsatn, &row) in self.deletes.iter() {
            let pk = derive_pk(row);
            delete_pks.insert(pk, (bsatn, row));
        }

        // Compute the PK -> Row for inserts,
        // removing from inserts and deletes if there is a match in deletions.
        self.update_inserts = self
            .inserts
            .extract_if(|_, ins_row| {
                let pk = derive_pk(ins_row);
                let Some((del_bsatn, del_row)) = delete_pks.get(pk) else {
                    return false;
                };
                self.update_deletes.push(del_row);
                let _deleted = self.deletes.remove(del_bsatn);
                debug_assert!(_deleted.is_some());
                true
            })
            .map(|(_, ins_row)| ins_row)
            .collect::<Vec<_>>();
    }

    /// Returns whether the applied diff is empty.
    pub(super) fn is_empty(&self) -> bool {
        self.deletes.is_empty()
            && self.inserts.is_empty()
            && self.update_deletes.is_empty()
            && self.update_inserts.is_empty()
    }

    /// Returns the deleted rows in this diff.
    pub(super) fn deletes(&self) -> impl '_ + Iterator<Item = &'r Row> {
        self.deletes.values().copied()
    }

    /// Returns the inserted rows in this diff.
    pub(super) fn inserts(&self) -> impl '_ + Iterator<Item = &'r Row> {
        self.inserts.values().copied()
    }

    /// Returns the updated rows in this diff.
    /// This will be empty if [`Self::derive_updates`] never ran.
    pub(super) fn updates(&self) -> impl '_ + Iterator<Item = (&'r Row, &'r Row)> {
        self.update_deletes
            .iter()
            .copied()
            .zip(self.update_inserts.iter().copied())
    }
}

impl<Row> TableCache<Row> {
    fn debug_log(&self, body: impl FnOnce(&mut File) -> std::result::Result<(), std::io::Error>) {
        debug_log(&self.extra_logging, body);
    }
}

impl<Row: Clone + Debug + Send + Sync + 'static> TableCache<Row> {
    /// Apply one delete. A delete of a row this table does not hold changes
    /// nothing and is described in `mismatches`: the server held a row this
    /// cache never received, so the cache no longer mirrors the server.
    fn handle_delete<'r>(
        &mut self,
        inserts: &mut RowEventMap<'_, Row>,
        deletes: &mut RowEventMap<'r, Row>,
        delete: &'r WithBsatn<Row>,
        mismatches: &mut Vec<String>,
    ) {
        // Extract the entry and decrement the `ref_count`.
        // Only create a delete event if `ref_count = 0`.
        let Entry::Occupied(mut entry) = self.entries.entry(delete.bsatn.clone()) else {
            self.debug_log(|file| {
                writeln!(file, "`handle_delete` for table with row type {}: a delete update should correspond to an existing row in the table cache, but the row {delete:?} was not present", std::any::type_name::<Row>())?;
                writeln!(file, "table contents:")?;
                for (bsatn, RowEntry { row, ref_count }) in self.entries.iter() {
                    writeln!(file, "\t{bsatn:?}\n\t\t{row:?}\n\t\tref_count {ref_count}")?;
                }
                Ok(())
            });
            mismatches.push(format!(
                "the server deleted a row the cache does not hold: {}",
                abbreviated(&format!("{:?}", delete.row))
            ));
            return;
        };
        let ref_count = &mut entry.get_mut().ref_count;
        *ref_count -= 1;
        if *ref_count == 0 {
            entry.remove();
            self.held = self.held.saturating_sub(self.row_bytes(delete.bsatn.len()));
            deletes.insert(&delete.bsatn, &delete.row);

            // While one might think the host never sends us a delete-insert pair for the same row `r0`,
            // it actually may, given the right joins.
            //
            // For example, consider three tables `r`, `s`, and `t`.
            // Let's suppose the client has subscribed to `r ⋉ s` and `r ⋉ t`:
            // ```sql
            // SELECT r.* FROM r JOIN s ON r.id = s.id;
            // SELECT r.* FROM r JOIN t ON r.id = t.id;
            // ```
            //
            // A transaction then:
            // - deletes a row `t0` which results in `delete r0` being sent.
            // - inserts a row `s0` which results in `insert r0` being sent.
            //
            // That is, we end up with `[delete r0, insert r0]`.
            inserts.remove(&*delete.bsatn);
        }
    }

    fn handle_insert<'r>(&mut self, inserts: &mut RowEventMap<'r, Row>, insert: &'r WithBsatn<Row>) {
        let row_bytes = self.row_bytes(insert.bsatn.len());
        let held = &mut self.held;
        let entry = self.entries.entry(insert.bsatn.clone());
        let entry = entry.or_insert_with(|| {
            *held += row_bytes;
            // First time inserting this row, so let's add an insertion event.
            inserts.insert(&insert.bsatn, &insert.row);
            RowEntry {
                row: Arc::new(insert.row.clone()),
                ref_count: 0,
            }
        });
        entry.ref_count += 1;
    }

    /// Apply all the deletes and inserts recorded in `diff`.
    /// Return a [`TableAppliedDiff`] which encodes the actual changes to rows present or deleted
    /// after taking into account rows' refcounts.
    ///
    /// The resulting [`TableAppliedDiff`] will contain only deletes and inserts.
    /// Its `update_deletes` and `update_inserts` fields will be empty.
    /// The caller should use [`TableAppliedDiff::with_updates_by_pk`] to merge delete/insert pairs
    /// and populate the `update_*` fields.
    ///
    /// Each change the cache cannot apply as stated, because it does not hold
    /// what the server held, is described in `mismatches`; the rest of the diff
    /// is applied.
    fn apply_diff<'r>(
        &mut self,
        diff: &'r TableUpdate<Row>,
        mismatches: &mut Vec<String>,
    ) -> TableAppliedDiff<'r, Row> {
        if let Some(stored) = &mut self.stored {
            return stored.apply_diff(diff, mismatches);
        }

        // Apply all inserts and collect all `ref_count: 0 -> 1` events.
        // Inserts are applied before deletes so that a delete and an insert
        // of one row in one diff cancel out, and to avoid duplicate index
        // insertion errors.
        let mut insert_events = <_>::default();
        for insert in &diff.inserts {
            self.handle_insert(&mut insert_events, insert);
        }

        // Apply all deletes and collect all `ref_count -> 0` events.
        let mut delete_events = <_>::default();
        for delete in &diff.deletes {
            self.handle_delete(&mut insert_events, &mut delete_events, delete, mismatches);
        }

        // Update indices.
        // We apply deletes first to make space for later insertions
        // and to avoid duplicates in any unique index.
        for (name, index) in self.unique_indices.iter_mut() {
            for row in delete_events.values() {
                if let Err(key) = index.remove_row(row) {
                    mismatches.push(format!(
                        "the server deleted a row whose `{name}` the cache's index does not hold: {}",
                        abbreviated(&key)
                    ));
                }
            }
            for bsatn in insert_events.keys() {
                // An insert event names a row the table took in this diff.
                let Some(entry) = self.entries.get(*bsatn) else {
                    continue;
                };
                if let Err(key) = index.add_row(Arc::clone(&entry.row)) {
                    mismatches.push(format!(
                        "the server inserted a row whose `{name}` the cache already holds under another row: {}",
                        abbreviated(&key)
                    ));
                }
            }
        }

        TableAppliedDiff {
            deletes: delete_events,
            inserts: insert_events,
            update_deletes: Vec::new(),
            update_inserts: Vec::new(),
        }
    }

    fn find_by_unique_index(&self, unique_index_name: &'static str, key: &'_ dyn std::any::Any) -> Option<Row> {
        if let Some(stored) = &self.stored {
            assert!(
                stored.column == unique_index_name,
                "No such unique index: {unique_index_name}"
            );
            return stored.find(&(stored.key_of_column)(key));
        }
        let index = self
            .unique_indices
            .get(unique_index_name)
            .unwrap_or_else(|| panic!("No such unique index: {unique_index_name}"));
        index.find_row(key).cloned()
    }

    /// Called by the codegen when initializing the client cache during [`crate::DbConnectionBuilder::build`].
    pub fn add_unique_constraint<Col>(&mut self, unique_index_name: &'static str, get_unique_col: fn(&Row) -> &Col)
    where
        Col: Any + Clone + std::hash::Hash + Eq + Send + Sync + std::fmt::Debug + 'static,
        Row: DeserializeOwned,
    {
        assert!(self.len() == 0, "Cannot add a unique constraint to a populated table; constraints should only be added during initialization, before subscribing to any rows.");
        if self
            .unique_indices
            .insert(
                unique_index_name,
                Box::new(UniqueIndexImpl {
                    get_unique_col,
                    rows: Default::default(),
                }),
            )
            .is_some()
        {
            panic!("Duplicate unique constraint name {unique_index_name}");
        }
        // A store keeps rows by one column. A table with more keeps them here.
        self.stored = self.store.take().map(|store| StoredRows {
            store,
            column: unique_index_name,
            key_of: Box::new(move |row| format!("{:?}", get_unique_col(row))),
            key_of_column: Box::new(|key| {
                format!(
                    "{:?}",
                    key.downcast_ref::<Col>()
                        .expect("a unique column is looked up by its own type")
                )
            }),
            decode: |bytes| bsatn::from_slice(bytes).ok(),
            len: 0,
        });
    }
}

impl<Row: Debug> StoredRows<Row> {
    /// [`TableCache::apply_diff`] for rows in a store, with the same events
    /// and the same mismatches.
    fn apply_diff<'r>(
        &mut self,
        diff: &'r TableUpdate<Row>,
        mismatches: &mut Vec<String>,
    ) -> TableAppliedDiff<'r, Row> {
        let (mut inserts, mut deletes) = (RowEventMap::default(), RowEventMap::default());
        for insert in &diff.inserts {
            let key = (self.key_of)(&insert.row);
            let value = self.store.get(&key).unwrap_or_default();
            let mut versions = stored_versions(&value);
            match versions.iter_mut().find(|(_, row)| *row == &*insert.bsatn) {
                Some((count, _)) => *count += 1,
                None => {
                    versions.push((1, &insert.bsatn));
                    self.len += 1;
                    inserts.insert(&*insert.bsatn, &insert.row);
                }
            }
            self.write(&key, &versions);
        }
        for delete in &diff.deletes {
            let key = (self.key_of)(&delete.row);
            let value = self.store.get(&key).unwrap_or_default();
            let mut versions = stored_versions(&value);
            let Some(at) = versions.iter().position(|(_, row)| *row == &*delete.bsatn) else {
                mismatches.push(format!(
                    "the server deleted a row the cache does not hold: {}",
                    abbreviated(&format!("{:?}", delete.row))
                ));
                continue;
            };
            versions[at].0 -= 1;
            if versions[at].0 == 0 {
                versions.remove(at);
                self.len -= 1;
                deletes.insert(&*delete.bsatn, &delete.row);
                inserts.remove(&*delete.bsatn);
            }
            self.write(&key, &versions);
        }
        for row in inserts.values() {
            let key = (self.key_of)(row);
            let value = self.store.get(&key).unwrap_or_default();
            if stored_versions(&value).len() > 1 {
                mismatches.push(format!(
                    "the server inserted a row whose `{}` the cache already holds under another row: {}",
                    self.column,
                    abbreviated(&key)
                ));
            }
        }
        TableAppliedDiff {
            deletes,
            inserts,
            update_deletes: Vec::new(),
            update_inserts: Vec::new(),
        }
    }
}

/// A local mirror of the subscribed subset of the database.
pub struct ClientCache<M: SpacetimeModule + ?Sized> {
    /// "keyed" on the type `HashMap<&'static str, TableCache<Row>`.
    ///
    /// The strings are table names, since we may have multiple tables with the same row type.
    tables: Map<dyn Any + Send + Sync>,
    // One synthetic delete builder per table. Auto-reconnect combines these deletes
    // with new subscription inserts and applies them through the existing DbUpdate code.
    synthetic_delete_builders:
        HashMap<&'static str, fn(&Self, &'static str) -> spacetimedb_client_api_messages::websocket::v2::TableUpdate>,

    /// Clone of the [`crate::db_connection::DbContextImpl::extra_logging`].
    extra_logging: Option<SharedCell<File>>,

    /// What the updates applied since the last [`Self::take_mismatch`]
    /// stated that this cache could not apply.
    mismatch: Option<CacheMismatch>,

    _module: PhantomData<M>,
}

/// Changes a server update stated that the client cache could not apply as
/// stated, because the cache does not hold what the server held: a delete of
/// a row it lacks, or an insert under a unique key it holds under another row.
/// The cache no longer mirrors the server's rows, so the connection ends on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CacheMismatch {
    /// The first such change, with its table.
    pub(crate) first: String,
    /// How many changes in all.
    pub(crate) count: usize,
}

impl std::fmt::Display for CacheMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the client cache no longer mirrors the server's rows: {}",
            self.first
        )?;
        if self.count > 1 {
            write!(f, " (and {} more changes it could not apply)", self.count - 1)?;
        }
        write!(f, "; the connection ended on it")
    }
}

/// `text`, cut to at most [`ABBREVIATED_CHARS`] characters.
fn abbreviated(text: &str) -> String {
    match text.char_indices().nth(ABBREVIATED_CHARS) {
        Some((at, _)) => format!("{}...", &text[..at]),
        None => text.to_owned(),
    }
}

/// How much of a row or key a [`CacheMismatch`] quotes.
const ABBREVIATED_CHARS: usize = 400;

impl<M: SpacetimeModule> ClientCache<M> {
    pub(crate) fn new(extra_logging: Option<SharedCell<File>>) -> Self {
        Self {
            tables: Map::new(),
            synthetic_delete_builders: HashMap::default(),
            extra_logging,
            mismatch: None,
            _module: PhantomData,
        }
    }

    pub(crate) fn build_synthetic_deletes(&self) -> Vec<spacetimedb_client_api_messages::websocket::v2::TableUpdate> {
        self.synthetic_delete_builders
            .iter()
            .map(|(&name, build_deletes)| build_deletes(self, name))
            .collect()
    }

    /// What the updates applied since the last call stated that this cache
    /// could not apply, if anything.
    pub(crate) fn take_mismatch(&mut self) -> Option<CacheMismatch> {
        self.mismatch.take()
    }

    /// Get a handle on the [`TableCache`] which stores rows of type `Row` for the table `table_name`.
    pub(crate) fn get_table<Row: InModule<Module = M> + Send + Sync + 'static>(
        &self,
        table_name: &'static str,
    ) -> Option<&TableCache<Row>> {
        self.tables
            .get::<HashMap<&'static str, TableCache<Row>>>()
            .and_then(|tables_of_row_type| tables_of_row_type.get(table_name))
    }

    /// Called internally when updating the client cache in response to WebSocket messages,
    /// and by the codegen when initializing the client cache during [`crate::DbConnectionBuilder::build`].
    pub fn get_or_make_table<Row: InModule<Module = M> + Send + Sync + 'static>(
        &mut self,
        table_name: &'static str,
    ) -> &mut TableCache<Row> {
        self.synthetic_delete_builders
            .entry(table_name)
            .or_insert(|cache, name| {
                use spacetimedb_client_api_messages::websocket::{common::RowSizeHint, v2};
                let mut bytes = Vec::new();
                let mut offsets = Vec::new();
                if let Some(stored) = cache.get_table::<Row>(name).and_then(|table| table.stored.as_ref()) {
                    stored.store.each_after(None, &mut |_, value| {
                        for (count, bsatn) in stored_versions(value) {
                            for _ in 0..count {
                                offsets.push(bytes.len() as u64);
                                bytes.extend_from_slice(bsatn);
                            }
                        }
                        true
                    });
                } else if let Some(table) = cache.get_table::<Row>(name) {
                    for (bsatn, entry) in &table.entries {
                        for _ in 0..entry.ref_count {
                            offsets.push(bytes.len() as u64);
                            bytes.extend_from_slice(bsatn);
                        }
                    }
                }
                v2::TableUpdate {
                    table_name: name.into(),
                    rows: vec![v2::TableUpdateRows::PersistentTable(v2::PersistentTableRows {
                        inserts: v2::BsatnRowList::default(),
                        deletes: v2::BsatnRowList::new(RowSizeHint::RowOffsets(offsets.into()), bytes.into()),
                    })]
                    .into(),
                }
            });
        self.tables
            .entry::<HashMap<&'static str, TableCache<Row>>>()
            .or_default()
            .entry(table_name)
            .or_insert_with(|| {
                let store = ROW_STORE.get().and_then(|store_for| store_for(table_name));
                if store.is_some() {
                    crate::initial_rows::note_in_a_store(table_name);
                }
                TableCache::new(self.extra_logging.clone(), store)
            })
    }

    /// Apply all the mutations in `diff`
    /// to the [`TableCache`] which stores rows of type `Row` for the table `table_name`.
    pub fn apply_diff_to_table<'r, Row: InModule<Module = M> + Clone + Debug + Send + Sync + 'static>(
        &mut self,
        table_name: &'static str,
        diff: &'r TableUpdate<Row>,
    ) -> TableAppliedDiff<'r, Row> {
        if diff.is_empty() {
            return <_>::default();
        }

        let table = self.get_or_make_table::<Row>(table_name);

        let mut mismatches = Vec::new();
        let applied = table.apply_diff(diff, &mut mismatches);
        publish_held(table_name, table.held_bytes());
        if let Some(first) = mismatches.first() {
            let mismatch = self.mismatch.get_or_insert_with(|| CacheMismatch {
                first: format!("in `{table_name}`, {first}"),
                count: 0,
            });
            mismatch.count += mismatches.len();
        }
        applied
    }
}

/// Internal implementation of a generated `TableHandle` struct,
/// which mediates access to a table in the client cache.
///
/// `TableHandle`s don't actually hold a direct reference to the table they access,
/// as that would require both gnarly lifetimes and also a `MutexGuard` on the client cache.
/// Instead, they hold an `Arc<Mutex>` on the whole [`ClientCache`],
/// with every operation through the table handle
/// acquiring the lock only for the duration of the operation,
/// calling [`ClientCache::get_table`] and then discarding its reference before returning.
pub struct TableHandle<Row: InModule> {
    pub(crate) client_cache: SharedCell<ClientCache<Row::Module>>,
    /// Handle on the connection's `pending_mutations_send` channel,
    /// so we can send callback-related [`PendingMutation`] messages.
    pub(crate) pending_mutations: mpsc::UnboundedSender<PendingMutation<Row::Module>>,

    /// The name of the table.
    pub(crate) table_name: &'static str,
}

impl<Row: InModule> Clone for TableHandle<Row> {
    fn clone(&self) -> Self {
        Self {
            client_cache: Arc::clone(&self.client_cache),
            pending_mutations: self.pending_mutations.clone(),
            table_name: self.table_name,
        }
    }
}

impl<Row: InModule + Send + Sync + Clone + 'static> TableHandle<Row> {
    /// Read something out of the [`TableCache`] which this `TableHandle` accesses.
    fn with_table_cache<Res>(&self, get: impl FnOnce(&TableCache<Row>) -> Res) -> Res {
        let client_cache = self.client_cache.lock().unwrap();
        client_cache
            .get_table::<Row>(self.table_name)
            .map(get)
            .unwrap_or_else(|| panic!("No such table: {}", self.table_name))
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    pub fn count(&self) -> u64 {
        self.with_table_cache(|table| table.len() as u64)
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    ///
    /// The rows are the table's as they stand at this call. The cache's lock is
    /// held for as long as a reference to each takes; a row is copied as the
    /// iterator reaches it.
    pub fn iter(&self) -> impl Iterator<Item = Row> + use<Row> {
        self.with_table_cache(TableCache::rows)
    }

    /// See [`DbContextImpl::queue_mutation`].
    fn queue_mutation(&self, mutation: PendingMutation<Row::Module>) {
        self.pending_mutations.unbounded_send(mutation).unwrap();
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    pub fn on_insert(
        &self,
        mut callback: impl FnMut(&<Row::Module as SpacetimeModule>::EventContext, &Row) + Send + 'static,
    ) -> CallbackId {
        let callback_id = CallbackId::get_next();
        self.queue_mutation(PendingMutation::AddInsertCallback {
            table: self.table_name,
            callback: Box::new(move |ctx, row| {
                let row = row.downcast_ref::<Row>().unwrap();
                callback(ctx, row);
            }),
            callback_id,
        });
        callback_id
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    pub fn remove_on_insert(&self, callback: CallbackId) {
        self.queue_mutation(PendingMutation::RemoveInsertCallback {
            table: self.table_name,
            callback_id: callback,
        });
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    pub fn on_delete(
        &self,
        mut callback: impl FnMut(&<Row::Module as SpacetimeModule>::EventContext, &Row) + Send + 'static,
    ) -> CallbackId {
        let callback_id = CallbackId::get_next();
        self.queue_mutation(PendingMutation::AddDeleteCallback {
            table: self.table_name,
            callback: Box::new(move |ctx, row| {
                let row = row.downcast_ref::<Row>().unwrap();
                callback(ctx, row);
            }),
            callback_id,
        });
        callback_id
    }

    /// Called by the autogenerated implementation of the [`crate::Table`] method of the same name.
    pub fn remove_on_delete(&self, callback: CallbackId) {
        self.queue_mutation(PendingMutation::RemoveDeleteCallback {
            table: self.table_name,
            callback_id: callback,
        });
    }

    /// Called by the autogenerated implementation of the [`crate::TableWithPrimaryKey`] method of the same name.
    pub fn on_update(
        &self,
        mut callback: impl FnMut(&<Row::Module as SpacetimeModule>::EventContext, &Row, &Row) + Send + 'static,
    ) -> CallbackId {
        let callback_id = CallbackId::get_next();
        self.queue_mutation(PendingMutation::AddUpdateCallback {
            table: self.table_name,
            callback: Box::new(move |ctx, old, new| {
                let old = old.downcast_ref::<Row>().unwrap();
                let new = new.downcast_ref::<Row>().unwrap();
                callback(ctx, old, new);
            }),
            callback_id,
        });
        callback_id
    }

    /// Called by the autogenerated implementation of the [`crate::TableWithPrimaryKey`] method of the same name.
    pub fn remove_on_update(&self, callback: CallbackId) {
        self.queue_mutation(PendingMutation::RemoveUpdateCallback {
            table: self.table_name,
            callback_id: callback,
        });
    }

    /// Called by autogenerated unique index access methods.
    pub fn get_unique_constraint<Col>(&self, constraint_name: &'static str) -> UniqueConstraintHandle<Row, Col> {
        UniqueConstraintHandle {
            table_handle: self.clone(),
            unique_index_name: constraint_name,
            _phantom: PhantomData,
        }
    }
}

/// A fake implementation of a unique index.
///
/// This struct should allow efficient point queries of a particular field in the table,
/// but our current implementation just does a full scan.
///
/// Like [`TableHandle`], unique constraint handles don't hold a direct reference to their table
/// or an index within it. (No such index currently exists, anyways.)
/// Instead, they hold a handle on the whole [`ClientCache`],
/// and acquire short-lived exclusive access to it during operations.
pub struct UniqueConstraintHandle<Row: InModule, Col> {
    table_handle: TableHandle<Row>,
    unique_index_name: &'static str,
    _phantom: PhantomData<HashMap<Col, Row>>,
}

impl<
        Row: Clone + Debug + InModule + Send + Sync + 'static,
        Col: std::any::Any + Eq + std::hash::Hash + Clone + Send + Sync + std::fmt::Debug + 'static,
    > UniqueConstraintHandle<Row, Col>
{
    pub fn find(&self, col_val: &Col) -> Option<Row> {
        self.table_handle
            .with_table_cache(|table| table.find_by_unique_index(self.unique_index_name, col_val))
    }
}

/// [`UniqueIndexImpl`], but with its `Col` type parameter erased.
pub trait UniqueIndexDyn: Send + Sync + 'static {
    /// The `Row` type parameter to [`UniqueIndexImpl`]; the type of rows in the indexed table.
    type Row: Clone + Send + Sync + 'static;

    /// Insert a new row into the index.
    ///
    /// When an existing row has the same value in the indexed column, `row`
    /// replaces it and the value, formatted, is the error.
    fn add_row(&mut self, row: Arc<Self::Row>) -> Result<(), String>;
    /// Delete a row from the index.
    ///
    /// When no resident row in the index has the same value in the indexed
    /// column, nothing changes and the value, formatted, is the error.
    ///
    /// Does not check that the row removed from the index is exactly equal to `row`,
    /// only that they have matching values in the indexed column.
    fn remove_row(&mut self, row: &Self::Row) -> Result<(), String>;
    /// Look up the row with `key` as its value in the indexed column,
    /// if such a row is resident in the client cache.
    ///
    /// Panics if `key` is not of the same type as the indexed column.
    fn find_row<'this>(&'this self, key: &'_ dyn std::any::Any) -> Option<&'this Self::Row>;
}

/// A unique index on a table with rows of type `Row`, indexing a column of type `Col`.
pub struct UniqueIndexImpl<Row, Col> {
    /// All the rows in the table, indexed by their unique column. Each is the
    /// allocation the table's own entry holds.
    rows: HashMap<Col, Arc<Row>>,
    /// Given a row, get the value of the indexed column.
    get_unique_col: fn(&Row) -> &Col,
}

impl<Row, Col> UniqueIndexDyn for UniqueIndexImpl<Row, Col>
where
    Row: Clone + Send + Sync + 'static,
    Col: Any + Clone + std::hash::Hash + Eq + Send + Sync + std::fmt::Debug + 'static,
{
    type Row = Row;
    fn add_row(&mut self, row: Arc<Self::Row>) -> Result<(), String> {
        let col = (self.get_unique_col)(&row).clone();
        match self.rows.insert(col, row) {
            Some(prev_row) => Err(format!("{:?}", (self.get_unique_col)(&prev_row))),
            None => Ok(()),
        }
    }
    fn remove_row(&mut self, row: &Self::Row) -> Result<(), String> {
        let col = (self.get_unique_col)(row);
        match self.rows.remove(col) {
            Some(_) => Ok(()),
            None => Err(format!("{col:?}")),
        }
    }
    fn find_row<'this>(&'this self, key: &'_ dyn std::any::Any) -> Option<&'this Self::Row> {
        let col = key
            .downcast_ref::<Col>()
            .expect("UniqueIndexDyn::find_row with key of incorrect type");
        self.rows.get(col).map(Arc::as_ref)
    }
}

#[cfg(test)]
mod rows_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A row that counts how often it is copied.
    #[derive(Debug)]
    struct Counted(u32, Arc<AtomicUsize>);

    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.1.fetch_add(1, Ordering::SeqCst);
            Self(self.0, Arc::clone(&self.1))
        }
    }

    /// Reading a table's rows copies none of them until the iterator reaches
    /// it, so the lock a read is made under is held for no copy; and the rows
    /// are the ones that stood as the read was made.
    #[test]
    fn a_tables_rows_are_copied_as_they_are_reached() {
        let copies = Arc::new(AtomicUsize::new(0));
        let row = |value: u32| WithBsatn {
            bsatn: Bytes::copy_from_slice(&value.to_le_bytes()),
            row: Counted(value, Arc::clone(&copies)),
        };
        let mut table: TableCache<Counted> = TableCache::new(None, None);
        let inserts = TableUpdate {
            inserts: (0..100).map(row).collect(),
            deletes: Vec::new(),
        };
        table.apply_diff(&inserts, &mut Vec::new());

        copies.store(0, Ordering::SeqCst);
        let mut rows = table.rows();
        assert_eq!(copies.load(Ordering::SeqCst), 0, "a read that reached no row copied some");
        let first = rows.next().expect("the table holds rows").0;
        assert_eq!(copies.load(Ordering::SeqCst), 1);

        let gone = TableUpdate {
            inserts: Vec::new(),
            deletes: (0..100).map(row).collect(),
        };
        table.apply_diff(&gone, &mut Vec::new());
        assert_eq!(table.rows().count(), 0);
        let mut seen: Vec<u32> = rows.map(|row| row.0).chain([first]).collect();
        seen.sort_unstable();
        assert_eq!(seen, (0..100).collect::<Vec<_>>());
        assert_eq!(copies.load(Ordering::SeqCst), 1, "a row the table let go of is taken as it is");
    }
}

#[cfg(test)]
mod held_tests {
    use super::*;

    fn row(bytes: &[u8], value: u32) -> WithBsatn<u32> {
        WithBsatn {
            bsatn: Bytes::copy_from_slice(bytes),
            row: value,
        }
    }

    #[test]
    fn what_a_table_holds_follows_its_rows() {
        let mut table: TableCache<u32> = TableCache::new(None, None);
        let a = row(&[1; 100], 1);
        let b = row(&[2; 10], 2);
        table.apply_diff(
            &TableUpdate {
                inserts: vec![a, b],
                deletes: Vec::new(),
            },
            &mut Vec::new(),
        );
        let both = table.held_bytes();
        assert!(both >= 2 * 110, "each row's bytes and its decoded value: {both}");

        // A row inserted again is one entry with a second reference: it holds
        // nothing more.
        table.apply_diff(
            &TableUpdate {
                inserts: vec![row(&[2; 10], 2)],
                deletes: Vec::new(),
            },
            &mut Vec::new(),
        );
        assert_eq!(table.held_bytes(), both);

        table.apply_diff(
            &TableUpdate {
                inserts: Vec::new(),
                deletes: vec![row(&[1; 100], 1)],
            },
            &mut Vec::new(),
        );
        let one = table.held_bytes();
        assert!(one < both && one >= 20, "the deleted row gives its bytes back: {one}");

        let both_copies = vec![row(&[2; 10], 2), row(&[2; 10], 2)];
        table.apply_diff(
            &TableUpdate {
                inserts: Vec::new(),
                deletes: both_copies,
            },
            &mut Vec::new(),
        );
        assert_eq!(table.held_bytes(), 0);
    }

    /// A row stands once however many unique indexes hold it, and is found
    /// through each of them until it is deleted.
    #[test]
    fn a_unique_index_shares_the_tables_row() {
        let mut table: TableCache<(u32, u32)> = TableCache::new(None, None);
        table.add_unique_constraint::<u32>("a", |row| &row.0);
        table.add_unique_constraint::<u32>("b", |row| &row.1);
        let both = || {
            vec![WithBsatn {
                bsatn: Bytes::from_static(&[1, 2]),
                row: (1, 2),
            }]
        };
        for _ in 0..2 {
            let mut mismatches = Vec::new();
            table.apply_diff(
                &TableUpdate {
                    inserts: both(),
                    deletes: Vec::new(),
                },
                &mut mismatches,
            );
            let held = Arc::clone(&table.entries.values().next().unwrap().row);
            assert_eq!(Arc::strong_count(&held), 4, "the table, two indexes and this test");
            assert_eq!(table.find_by_unique_index("a", &1u32).as_ref(), Some(&*held));
            assert_eq!(table.find_by_unique_index("b", &2u32).as_ref(), Some(&*held));

            table.apply_diff(
                &TableUpdate {
                    inserts: Vec::new(),
                    deletes: both(),
                },
                &mut mismatches,
            );
            assert_eq!(Arc::strong_count(&held), 1, "a deleted row is let go everywhere");
            assert_eq!(table.find_by_unique_index("a", &1u32), None);
            assert!(mismatches.is_empty(), "{mismatches:?}");
        }
    }
}

#[cfg(test)]
mod mismatch_tests {
    use super::*;

    fn row(bytes: &[u8], value: u32) -> WithBsatn<u32> {
        WithBsatn {
            bsatn: Bytes::copy_from_slice(bytes),
            row: value,
        }
    }

    fn held(table: &TableCache<u32>) -> Vec<u32> {
        let mut rows: Vec<u32> = table.entries.values().map(|e| *e.row).collect();
        rows.sort();
        rows
    }

    /// A delete of a row the table does not hold is described, and the rest
    /// of the diff applies.
    #[test]
    fn a_delete_of_a_row_the_table_lacks_is_described_and_the_rest_applies() {
        let mut table: TableCache<u32> = TableCache::new(None, None);
        let mut mismatches = Vec::new();
        table.apply_diff(
            &TableUpdate {
                inserts: vec![row(&[1], 1)],
                deletes: Vec::new(),
            },
            &mut mismatches,
        );
        assert!(mismatches.is_empty(), "{mismatches:?}");

        let diff = TableUpdate {
            inserts: vec![row(&[3], 3)],
            deletes: vec![row(&[2], 2)],
        };
        let applied = table.apply_diff(&diff, &mut mismatches);

        assert_eq!(
            mismatches,
            vec!["the server deleted a row the cache does not hold: 2".to_owned()]
        );
        assert_eq!(applied.deletes().count(), 0, "a row the table lacks reads as no delete");
        assert_eq!(applied.inserts().copied().collect::<Vec<_>>(), vec![3]);
        assert_eq!(held(&table), vec![1, 3]);
    }

    /// An insert under a unique key the table holds under another row is
    /// described, and the index then holds the inserted row.
    #[test]
    fn an_insert_under_a_unique_key_held_by_another_row_is_described() {
        let mut table: TableCache<u32> = TableCache::new(None, None);
        table.add_unique_constraint::<u32>("id", |row| row);
        let mut mismatches = Vec::new();
        table.apply_diff(
            &TableUpdate {
                inserts: vec![row(&[1, 0], 1)],
                deletes: Vec::new(),
            },
            &mut mismatches,
        );
        assert!(mismatches.is_empty(), "{mismatches:?}");

        // The row's bytes changed under the same key in a transaction this
        // cache never received, so the update deletes bytes the cache lacks.
        let diff = TableUpdate {
            inserts: vec![row(&[1, 2], 1)],
            deletes: vec![row(&[1, 1], 1)],
        };
        table.apply_diff(&diff, &mut mismatches);

        assert_eq!(
            mismatches,
            vec![
                "the server deleted a row the cache does not hold: 1".to_owned(),
                "the server inserted a row whose `id` the cache already holds under another row: 1".to_owned(),
            ]
        );
        assert_eq!(table.find_by_unique_index("id", &1u32), Some(1));
    }

    /// A delete of a row the index does not hold is described.
    #[test]
    fn a_delete_the_index_lacks_is_described() {
        let mut index = UniqueIndexImpl::<u32, u32> {
            rows: Default::default(),
            get_unique_col: |row| row,
        };
        assert_eq!(index.add_row(Arc::new(4)), Ok(()));
        assert_eq!(index.remove_row(&5), Err("5".to_owned()));
        assert_eq!(index.remove_row(&4), Ok(()));
    }

    /// The first mismatch of an update names its table, and the count covers
    /// every one.
    #[test]
    fn the_cache_names_the_first_mismatch_and_counts_them_all() {
        let mismatch = CacheMismatch {
            first: "in `t`, the server deleted a row the cache does not hold: 2".to_owned(),
            count: 3,
        };
        assert_eq!(
            mismatch.to_string(),
            "the client cache no longer mirrors the server's rows: in `t`, the server deleted a row the cache does \
             not hold: 2 (and 2 more changes it could not apply); the connection ended on it"
        );
        let long = "x".repeat(ABBREVIATED_CHARS + 10);
        assert_eq!(abbreviated(&long).chars().count(), ABBREVIATED_CHARS + 3);
    }
}

#[cfg(test)]
mod stored_tests {
    use super::*;
    use std::collections::BTreeMap;

    #[derive(Clone, Default)]
    struct Memory(BTreeMap<String, Vec<u8>>);

    impl RowStore for Memory {
        fn get(&self, key: &str) -> Option<Vec<u8>> {
            self.0.get(key).cloned()
        }
        fn put(&mut self, key: &str, value: &[u8]) {
            self.0.insert(key.to_owned(), value.to_vec());
        }
        fn remove(&mut self, key: &str) {
            self.0.remove(key);
        }
        fn each_after(&self, after: Option<&str>, each: &mut dyn FnMut(&str, &[u8]) -> bool) {
            for (key, value) in self
                .0
                .iter()
                .filter(|(key, _)| after.is_none_or(|after| key.as_str() > after))
            {
                if !each(key, value) {
                    return;
                }
            }
        }
        fn snapshot(&self) -> Box<dyn RowStore> {
            Box::new(self.clone())
        }
        fn held_bytes(&self) -> u64 {
            self.0.values().map(|value| value.len() as u64).sum()
        }
    }

    type Pair = (u32, String);

    fn row(id: u32, text: &str) -> WithBsatn<Pair> {
        let row = (id, text.to_owned());
        WithBsatn {
            bsatn: bsatn::to_vec(&row).unwrap().into(),
            row,
        }
    }

    fn table(store: Option<Box<dyn RowStore>>) -> TableCache<Pair> {
        let mut table: TableCache<Pair> = TableCache::new(None, store);
        table.add_unique_constraint::<u32>("id", |row| &row.0);
        table
    }

    fn sorted<'r>(rows: impl Iterator<Item = &'r Pair>) -> Vec<Pair> {
        let mut rows: Vec<_> = rows.cloned().collect();
        rows.sort();
        rows
    }

    /// A table in a store answers every update and every question as the same
    /// table in memory does: inserts, updates, rows of overlapping queries, a
    /// row that comes and goes in one update, and changes it cannot apply.
    #[test]
    fn rows_in_a_store_answer_as_rows_in_memory_do() {
        let (mut held, mut stored) = (table(None), table(Some(Box::new(Memory::default()))));
        assert!(stored.stored.is_some());
        // The rows the server holds, so the updates are ones it could send.
        let mut server: BTreeMap<u32, String> = BTreeMap::new();
        for step in 0..600u32 {
            let id = step.wrapping_mul(7_919) % 90;
            let text = format!("version {step}");
            let update = || match (step % 5, server.get(&id)) {
                (0 | 1, Some(old)) => TableUpdate {
                    inserts: vec![row(id, &text)],
                    deletes: vec![row(id, old)],
                },
                (2, Some(old)) => TableUpdate {
                    inserts: Vec::new(),
                    deletes: vec![row(id, old)],
                },
                (3, Some(old)) => TableUpdate {
                    inserts: vec![row(id, old)],
                    deletes: vec![row(id, old)],
                },
                (_, Some(old)) if step % 100 == 99 => TableUpdate {
                    inserts: Vec::new(),
                    deletes: vec![row(id, &format!("{old}?"))],
                },
                (_, Some(old)) => TableUpdate {
                    inserts: vec![row(id, old), row(id, old)],
                    deletes: vec![row(id, old), row(id, old)],
                },
                (_, None) => TableUpdate {
                    inserts: vec![row(id, &text)],
                    deletes: Vec::new(),
                },
            };
            let (left, right) = (update(), update());
            let (mut wrong_left, mut wrong_right) = (Vec::new(), Vec::new());
            let a = held.apply_diff(&left, &mut wrong_left);
            let b = stored.apply_diff(&right, &mut wrong_right);
            assert_eq!(sorted(a.inserts()), sorted(b.inserts()), "step {step}");
            assert_eq!(sorted(a.deletes()), sorted(b.deletes()), "step {step}");
            assert_eq!(wrong_left, wrong_right, "step {step}");
            match (step % 5, server.contains_key(&id)) {
                (0 | 1, _) | (_, false) => drop(server.insert(id, text.clone())),
                (2, true) => drop(server.remove(&id)),
                _ => {}
            }
            assert_eq!(held.len(), stored.len(), "step {step}");
            assert_eq!(
                held.find_by_unique_index("id", &id),
                stored.find_by_unique_index("id", &id),
                "step {step}"
            );
        }
        let mut all: Vec<Pair> = stored.stored.as_ref().unwrap().rows().collect();
        all.sort();
        assert_eq!(all, server.into_iter().collect::<Vec<_>>());
    }

    /// A walk reads every row once however many pages they make, as the store
    /// stood when it began.
    #[test]
    fn a_walk_reads_each_row_once_as_the_store_stood() {
        for count in [
            0,
            1,
            STORED_PAGE as u32 - 1,
            STORED_PAGE as u32,
            3 * STORED_PAGE as u32 + 7,
        ] {
            let mut table = table(Some(Box::new(Memory::default())));
            table.apply_diff(
                &TableUpdate {
                    inserts: (0..count).map(|id| row(id, "kept")).collect(),
                    deletes: Vec::new(),
                },
                &mut Vec::new(),
            );
            let rows = table.stored.as_ref().unwrap().rows();
            table.apply_diff(
                &TableUpdate {
                    inserts: vec![row(count, "later")],
                    deletes: Vec::new(),
                },
                &mut Vec::new(),
            );
            let mut ids: Vec<u32> = rows.map(|row| row.0).collect();
            ids.sort();
            assert_eq!(ids, (0..count).collect::<Vec<_>>());
        }
    }

    /// A table with a second unique column keeps its rows in memory.
    #[test]
    fn a_table_with_two_unique_columns_stays_in_memory() {
        let mut table = table(Some(Box::new(Memory::default())));
        table.add_unique_constraint::<String>("text", |row| &row.1);
        assert!(table.stored.is_none());
        table.apply_diff(
            &TableUpdate {
                inserts: vec![row(1, "one")],
                deletes: Vec::new(),
            },
            &mut Vec::new(),
        );
        assert_eq!(
            table.find_by_unique_index("text", &"one".to_owned()),
            Some((1, "one".to_owned()))
        );
    }
}
