// Creates very long lines that are not very readable.
#![allow(clippy::uninlined_format_args)]

use std::{
    sync::{Arc, Weak},
    time::Duration,
};

use anyhow::Context as _;
use futures::{channel::mpsc, StreamExt as _};
use log::{info, warn};
use parking_lot::RwLock;
use prometheus::{Histogram, IntGauge};
use spacetimedb_datastore::locking_tx_datastore::{committed_state::CommittedState, datastore::Locking};
use spacetimedb_durability::TxOffset;
use spacetimedb_lib::Identity;
use spacetimedb_runtime::sync::watch;
use spacetimedb_snapshot::{CompressionStats, DynSnapshotRepo};

use crate::metrics::ENGINE_METRICS;
use spacetimedb_runtime::Handle;

pub type SnapshotDatabaseState = Arc<RwLock<CommittedState>>;

/// Whether the [SnapshotWorker] should compress historical snapshots.
#[derive(Clone, Copy, Debug)]
pub enum Compression {
    Enabled,
    Disabled,
}

impl Compression {
    pub fn is_enabled(&self) -> bool {
        matches!(self, Self::Enabled)
    }
}

/// Represents a handle to a background task that takes snapshots of a
/// [SnapshotDatabaseState] and stores them on disk.
///
/// A snapshot can be [requested][Self::request_snapshot] and will be taken when
/// the background task gets scheduled and can acquire a write lock on the
/// database state, i.e. it happens at some point in the future.
///
/// The lock is only held to capture the state, not to write it to disk,
/// so the database keeps running transactions while a snapshot is being taken.
///
/// If the worker was created with [Compression::Enabled], it will compress
/// snapshots older than the latest one. Compression errors are logged, but do
/// not prevent the creation of new snapshots.
///
/// Whenever a snapshot is complete, its [TxOffset] is published to a channel,
/// to which one can [subscribe][Self::subscribe].
///
/// The [SnapshotWorker] handle is freely cloneable, so ownership can be shared
/// between the database and control code.
///
/// It is possible to re-use a [SnapshotWorker] to create a new database
/// instance: when passed to [super::relational_db::RelationalDB::open], the
/// worker's [SnapshotDatabaseState] will be replaced with the database's.
/// We use this for replicated databases when transitioning between the leader and follower states,
/// to preserve event subscriptions on the `SnapshotWorker`'s `snapshot_created` channel.
#[derive(Clone)]
pub struct SnapshotWorker {
    snapshot_created: watch::Sender<Option<TxOffset>>,
    request_snapshot: mpsc::UnboundedSender<Request>,
    snapshot_repository: Arc<DynSnapshotRepo>,
}

impl SnapshotWorker {
    /// Create a new [SnapshotWorker].
    ///
    /// The handle is only partially initialized, as it is lacking the
    /// [SnapshotDatabaseState]. This allows control code to [Self::subscribe]
    /// to future snapshots before handing off the worker to the database.
    pub fn new(snapshot_repository: Arc<DynSnapshotRepo>, compression: Compression, rt: Handle) -> Self {
        let database = snapshot_repository.database_identity();
        let latest_snapshot = snapshot_repository.latest_snapshot().ok().flatten();
        let (snapshot_created, _) = watch::channel(latest_snapshot);
        let (request_tx, request_rx) = mpsc::unbounded();

        let actor = SnapshotWorkerActor {
            snapshot_requests: request_rx,
            snapshot_repo: snapshot_repository.clone(),
            snapshot_created: snapshot_created.clone(),
            metrics: SnapshotMetrics::new(database),
            rt: rt.clone(),
            compression: compression.is_enabled().then(|| Compressor {
                snapshot_repo: snapshot_repository.clone(),
                metrics: CompressionMetrics::new(database),
                stats: <_>::default(),
                rt: rt.clone(),
            }),
        };
        rt.spawn(actor.run());

        Self {
            snapshot_created,
            request_snapshot: request_tx,
            snapshot_repository,
        }
    }

    /// Create a new [SnapshotWorker] on the current Tokio runtime.
    pub fn new_tokio_current(snapshot_repository: Arc<DynSnapshotRepo>, compression: Compression) -> Self {
        Self::new(snapshot_repository, compression, Handle::tokio_current())
    }

    /// Finish the initialization of [Self] by passing a [SnapshotDatabaseState],
    /// or replace the current [SnapshotDatabaseState] with a new one.
    ///
    /// This is called during construction of a [super::relational_db::RelationalDB].
    pub(crate) fn set_state(&self, state: SnapshotDatabaseState) {
        self.request_snapshot
            .unbounded_send(Request::ReplaceState(state))
            .expect("snapshot worker panicked");
    }

    /// Get the snapshot repo this worker is operating on.
    pub fn snapshot_repo(&self) -> Arc<DynSnapshotRepo> {
        self.snapshot_repository.clone()
    }

    /// Request a snapshot to be taken.
    ///
    /// The snapshot will be taken at some point in the future.
    /// The request is dropped if the handle is not yet fully initialized.
    ///
    /// Panics if the snapshot worker has closed the receive end of its queue(s),
    /// which is likely due to it having panicked.
    pub fn request_snapshot(&self) {
        self.request_snapshot
            .unbounded_send(Request::TakeSnapshot)
            .expect("snapshot worker panicked");
    }

    /// Like [`Self::request_snapshot`], but doesn't propogate panics from the worker.
    ///
    /// Used by the durability to request snapshots on commitlog segment rotation,
    /// since the durability should continue writing queued TXes even if the snapshot worker panics.
    pub fn request_snapshot_ignore_closed(&self) {
        let _ = self.request_snapshot.unbounded_send(Request::TakeSnapshot);
    }

    /// Subscribe to the latest snapshot candidate known to this worker.
    ///
    /// Note that the returned [`watch::Receiver`] only stores the most recent
    /// snapshot offset, if one exists, but can be turned into a [`futures::Stream`]
    /// using the `WatchStream` from the `tokio-stream` crate.
    pub fn subscribe(&self) -> watch::Receiver<Option<TxOffset>> {
        self.snapshot_created.subscribe()
    }
}

struct SnapshotMetrics {
    snapshot_timing_total: Histogram,
    snapshot_timing_inner: Histogram,
    snapshot_timing_fsync: Histogram,
}

impl SnapshotMetrics {
    fn new(db: Identity) -> Self {
        Self {
            snapshot_timing_total: ENGINE_METRICS.snapshot_creation_time_total.with_label_values(&db),
            snapshot_timing_inner: ENGINE_METRICS.snapshot_creation_time_inner.with_label_values(&db),
            snapshot_timing_fsync: ENGINE_METRICS.snapshot_creation_time_fsync.with_label_values(&db),
        }
    }
}

type WeakDatabaseState = Weak<RwLock<CommittedState>>;

enum Request {
    TakeSnapshot,
    ReplaceState(SnapshotDatabaseState),
}

struct SnapshotWorkerActor {
    snapshot_requests: mpsc::UnboundedReceiver<Request>,
    snapshot_repo: Arc<DynSnapshotRepo>,
    snapshot_created: watch::Sender<Option<TxOffset>>,
    metrics: SnapshotMetrics,
    rt: Handle,
    compression: Option<Compressor>,
}

impl SnapshotWorkerActor {
    /// Read messages from `snapshot_requests` indefinitely.
    ///
    /// For each [Request::TakeSnapshot] message, a snapshot of `database_state`
    /// is taken. The offset of each successfully created snapshot is sent to
    /// the `snapshot_created` channel.
    ///
    /// The database runs transactions while a snapshot is being taken, so more
    /// requests can arrive in the meantime. A single snapshot serves all the
    /// requests which are waiting when it is started.
    ///
    /// If compression is enabled, it is run after successful creation of a
    /// snapshot.
    ///
    /// The `snapshot_created` message is sent _after_ the compression pass
    /// finished (yet regardless of its success). Downstream tasks can thus
    /// expect that any locks on (valid) snapshots have been released when the
    /// message is received, unless a new snapshot request is already being
    /// processed.
    async fn run(mut self) {
        let database_identity = self.snapshot_repo.database_identity();
        let mut database_state: Option<WeakDatabaseState> = None;
        let mut next_request = None;
        loop {
            let req = match next_request.take() {
                Some(req) => req,
                None => match self.snapshot_requests.next().await {
                    Some(req) => req,
                    None => break,
                },
            };
            match req {
                Request::TakeSnapshot => {
                    next_request = self.skip_snapshot_requests();
                    let res = self
                        .maybe_take_snapshot(database_state.as_ref())
                        .await
                        // TODO: Review log level after lifecycle errors can be distinguished from snapshot creation failures.
                        .inspect_err(|e| warn!("database={database_identity} SnapshotWorker: {e:#}"));
                    if let Ok(snapshot_offset) = res {
                        self.maybe_compress_snapshots(snapshot_offset).await;
                        self.snapshot_created.send_replace(Some(snapshot_offset));
                    }
                }
                Request::ReplaceState(new_state) => {
                    database_state = Some(Arc::downgrade(&new_state));
                }
            }
        }
    }

    /// Drop the waiting requests up to and excluding the first one that is not
    /// [Request::TakeSnapshot], and return that one.
    fn skip_snapshot_requests(&mut self) -> Option<Request> {
        while let Ok(Some(req)) = self.snapshot_requests.try_next() {
            if !matches!(req, Request::TakeSnapshot) {
                return Some(req);
            }
        }
        None
    }

    async fn maybe_take_snapshot(&self, state: Option<&WeakDatabaseState>) -> anyhow::Result<TxOffset> {
        let state = state.context("database state not set, call `SnapshotWorker::set_state`")?;
        let state = Weak::upgrade(state).context("database state is already dropped")?;
        self.take_snapshot(state).await
    }

    async fn take_snapshot(&self, state: SnapshotDatabaseState) -> anyhow::Result<TxOffset> {
        let timer = self.metrics.snapshot_timing_total.start_timer();
        let inner_timer = self.metrics.snapshot_timing_inner.clone();

        let snapshot_repo = self.snapshot_repo.clone();
        let runtime = self.rt.clone();

        let database_identity = self.snapshot_repo.database_identity();

        let maybe_snapshot = runtime
            .spawn_blocking(move || {
                let _timer = inner_timer.start_timer();
                Locking::take_snapshot_internal(&state, snapshot_repo.as_ref())
            })
            .await
            .with_context(|| format!("error capturing snapshot of database {}", database_identity))?
            .with_context(|| {
                format!(
                    "refusing to take snapshot of database {} at TX offset -1",
                    database_identity
                )
            })?;
        let (snapshot_offset, unflushed_snapshot) = maybe_snapshot;
        let fsync_timer = self.metrics.snapshot_timing_fsync.clone();
        runtime
            .spawn_blocking(move || fsync_timer.observe_closure_duration(|| unflushed_snapshot.sync_all()))
            .await?;

        let elapsed = Duration::from_secs_f64(timer.stop_and_record());
        info!(
            "Captured snapshot of database {} at TX offset {} in {:?}",
            database_identity, snapshot_offset, elapsed,
        );

        Ok(snapshot_offset)
    }

    async fn maybe_compress_snapshots(&mut self, latest_snapshot: TxOffset) {
        if let Some(compressor) = self.compression.as_mut() {
            compressor.compress_snapshots(latest_snapshot).await
        }
    }
}

struct CompressionMetrics {
    timing_total: Histogram,
    timing_inner: Histogram,
    timing_single: Histogram,
    skipped: IntGauge,
    compressed: IntGauge,
    objects_compressed: IntGauge,
    objects_hardlinked: IntGauge,
}

impl CompressionMetrics {
    fn new(db: Identity) -> Self {
        Self {
            timing_total: ENGINE_METRICS.snapshot_compression_time_total.with_label_values(&db),
            timing_inner: ENGINE_METRICS.snapshot_compression_time_inner.with_label_values(&db),
            timing_single: ENGINE_METRICS.snapshot_compression_time_single.with_label_values(&db),
            skipped: ENGINE_METRICS.snapshot_compression_skipped.with_label_values(&db),
            compressed: ENGINE_METRICS.snapshot_compression_compressed.with_label_values(&db),
            objects_compressed: ENGINE_METRICS
                .snapshot_compression_objects_compressed
                .with_label_values(&db),
            objects_hardlinked: ENGINE_METRICS
                .snapshot_compression_objects_hardlinked
                .with_label_values(&db),
        }
    }

    fn report_and_reset(
        &self,
        CompressionStats {
            skipped,
            compression_timings,
            objects,
            // Don't reset `last_compressed`, we need it for the next run.
            last_compressed: _,
        }: &mut CompressionStats,
    ) {
        self.skipped.set(*skipped as _);
        *skipped = 0;

        self.compressed.set(compression_timings.len() as _);
        for duration in compression_timings.drain(..) {
            self.timing_single.observe(duration.as_secs_f64());
        }

        self.objects_compressed.set(objects.compressed as _);
        self.objects_hardlinked.set(objects.hardlinked as _);
        objects.reset();
    }
}

struct Compressor {
    snapshot_repo: Arc<DynSnapshotRepo>,
    metrics: CompressionMetrics,
    stats: Option<CompressionStats>,
    rt: Handle,
}

impl Compressor {
    /// Traverse the snapshots in `self.snapshot_repository` up to and excluding
    /// `latest_snapshot` and compress all snapshots that are not yet compressed.
    ///
    /// Processes the snapshots in ascending order and stops when an error
    /// occurs.
    ///
    /// The first invocation on this [Compressor] instance will traverse all
    /// snapshots, i.e. the range `..latest_snapshot`.
    /// The latest compressed snapshot is stored internally, so subsequent
    /// invocations will visit `(last_compressed + 1)..latest_snapshot`.
    async fn compress_snapshots(&mut self, latest_snapshot: TxOffset) {
        let timer = self.metrics.timing_total.start_timer();
        let inner_timer = self.metrics.timing_inner.clone();

        let snapshot_repo = self.snapshot_repo.clone();
        let database_identity = snapshot_repo.database_identity();

        let start = self
            .stats
            .as_ref()
            .and_then(|stats| stats.last_compressed)
            // If last compressed is `Some`, exclude it from the range.
            .map(|last_compressed| last_compressed + 1)
            // Otherwise, start at zero.
            .unwrap_or_default();
        let range = start..latest_snapshot;
        let mut stats = self.stats.take().unwrap_or_default();

        let rt = self.rt.clone();
        let (mut stats, res) = rt
            .spawn_blocking({
                let range = range.clone();
                move || {
                    let _timer = inner_timer.start_timer();
                    let res = snapshot_repo.compress_snapshots(&mut stats, range);
                    (stats, res)
                }
            })
            .await;
        let elapsed = Duration::from_secs_f64(timer.stop_and_record());
        self.metrics.report_and_reset(&mut stats);
        // Store stats for reuse.
        // `stats.last_compressed` is unchanged,
        // we'll use it as the range start in the next invocation.
        self.stats = Some(stats);

        if let Err(e) = res {
            warn!(
                "Error compressing snapshot range {:?} of database {}: {:#}",
                range, database_identity, e
            );
        } else {
            info!(
                "Compressed snapshot range {:?} of database {} in {:?}",
                range, database_identity, elapsed
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        sync::{
            atomic::{AtomicBool, AtomicU64, Ordering},
            OnceLock,
        },
        thread,
    };

    use pretty_assertions::assert_eq;
    use spacetimedb_datastore::{
        execution_context::Workload,
        traits::{Tx as _, TxDatastore as _},
    };
    use spacetimedb_lib::{db::raw_def::v9::RawModuleDefV9Builder, AlgebraicType, ProductType};
    use spacetimedb_paths::{server::SnapshotsPath, FromPathUnchecked as _};
    use spacetimedb_primitives::TableId;
    use spacetimedb_sats::{product, raw_identifier::RawIdentifier, ProductValue};
    use spacetimedb_schema::{def::ModuleDef, schema::Schema as _, schema::TableSchema};
    use spacetimedb_snapshot::{
        BoxedPendingSnapshot, CapturedState, ReconstructedSnapshot, SnapshotError, SnapshotRepo, SnapshotRepository,
    };
    use spacetimedb_table::{page_pool::PagePool, tiered::TieredStorageConfig};
    use tempfile::TempDir;

    use super::*;
    use crate::relational_db::{
        tests_utils::{begin_mut_tx, insert, TestDB},
        RelationalDB,
    };

    /// A row big enough that a few hundred of them take several pages,
    /// with one column stored in the page and one stored in the blob store.
    fn row(id: u64) -> ProductValue {
        product![id, format!("{id:0>800}"), format!("{id:0>5000}")]
    }

    fn create_table(db: &RelationalDB) -> anyhow::Result<TableId> {
        let columns = ProductType::from([
            ("id", AlgebraicType::U64),
            ("in_page", AlgebraicType::String),
            ("in_blob_store", AlgebraicType::String),
        ]);
        let mut builder = RawModuleDefV9Builder::new();
        builder.build_table_with_new_type(RawIdentifier::new("rows"), columns, true);
        let def: ModuleDef = builder.finish().try_into()?;
        let schema = TableSchema::from_module_def(&def, def.table("rows").unwrap(), (), TableId::SENTINEL);
        Ok(db.with_auto_commit(Workload::ForTests, |tx| db.create_table(tx, schema))?)
    }

    /// In a single transaction, delete the rows `delete` and insert the rows `insert_ids`.
    fn replace_rows(
        db: &RelationalDB,
        table_id: TableId,
        delete: impl IntoIterator<Item = u64>,
        insert_ids: impl IntoIterator<Item = u64>,
    ) -> anyhow::Result<TxOffset> {
        let mut tx = begin_mut_tx(db);
        db.delete_by_rel(&mut tx, table_id, delete.into_iter().map(row));
        for id in insert_ids {
            insert(db, &mut tx, table_id, &row(id))?;
        }
        let (tx_offset, ..) = db.commit_tx(tx)?.expect("commit failed");
        Ok(tx_offset)
    }

    fn row_ids(datastore: &Locking, table_id: TableId) -> anyhow::Result<BTreeSet<u64>> {
        let tx = datastore.begin_tx(Workload::ForTests);
        let ids = datastore
            .iter_tx(&tx, table_id)?
            .map(|row_ref| {
                let found = row_ref?.to_product_value();
                let id = *found.elements[0].as_u64().unwrap();
                assert_eq!(found, row(id));
                Ok(id)
            })
            .collect::<anyhow::Result<_>>();
        let _ = datastore.release_tx(tx);
        ids
    }

    fn live_row_ids(db: &RelationalDB, table_id: TableId) -> anyhow::Result<BTreeSet<u64>> {
        db.with_read_only(Workload::ForTests, |tx| {
            Ok(db
                .iter(tx, table_id)?
                .map(|row_ref| row_ref.map(|row_ref| *row_ref.to_product_value().elements[0].as_u64().unwrap()))
                .collect::<Result<_, _>>()?)
        })
    }

    fn restored_row_ids(repo: &DynSnapshotRepo, offset: TxOffset, table_id: TableId) -> anyhow::Result<BTreeSet<u64>> {
        let config = TieredStorageConfig::new_for_test();
        let snapshot = repo.read_snapshot(offset, &config.page_pool)?;
        row_ids(&Locking::restore_from_snapshot(snapshot, config)?, table_id)
    }

    fn open_repo() -> anyhow::Result<(TempDir, SnapshotRepository)> {
        let dir = tempfile::tempdir()?;
        let repo = SnapshotRepository::open(SnapshotsPath::from_path_unchecked(dir.path()), Identity::ZERO, 0)?;
        Ok((dir, repo))
    }

    /// A snapshot repository which waits for a transaction to commit before it writes a snapshot.
    struct CommitBeforeWriting<F> {
        repo: SnapshotRepository,
        commit: F,
    }

    impl<F: Fn() + Send + Sync + Clone + 'static> SnapshotRepo for CommitBeforeWriting<F> {
        type Pending = BoxedPendingSnapshot;

        fn database_identity(&self) -> Identity {
            self.repo.database_identity()
        }

        fn create_snapshot(&self, state: CapturedState, tx_offset: TxOffset) -> Result<Self::Pending, SnapshotError> {
            let (done, wait) = std::sync::mpsc::channel();
            let commit = self.commit.clone();
            thread::spawn(move || {
                commit();
                let _ = done.send(());
            });
            wait.recv_timeout(Duration::from_secs(30))
                .expect("a transaction did not commit while the snapshot was being taken");
            SnapshotRepo::create_snapshot(&self.repo, state, tx_offset)
        }

        fn read_snapshot(&self, offset: TxOffset, pool: &PagePool) -> Result<ReconstructedSnapshot, SnapshotError> {
            self.repo.read_snapshot(offset, pool)
        }

        fn latest_snapshot_older_than(&self, upper_bound: TxOffset) -> Result<Option<TxOffset>, SnapshotError> {
            self.repo.latest_snapshot_older_than(upper_bound)
        }

        fn compress_snapshots(
            &self,
            stats: &mut CompressionStats,
            range: std::ops::Range<TxOffset>,
        ) -> Result<(), SnapshotError> {
            self.repo.compress_snapshots(stats, range)
        }

        fn invalidate_newer_snapshots(&self, upper_bound: TxOffset) -> Result<(), SnapshotError> {
            self.repo.invalidate_newer_snapshots(upper_bound)
        }

        fn invalidate_snapshot(&self, tx_offset: TxOffset) -> Result<(), SnapshotError> {
            self.repo.invalidate_snapshot(tx_offset)
        }
    }

    #[test]
    fn transactions_commit_while_a_snapshot_is_being_written() -> anyhow::Result<()> {
        let db = TestDB::in_memory()?;
        let table_id = create_table(&db)?;
        let before = BTreeSet::from_iter(0..300);
        let offset = replace_rows(&db, table_id, [], before.iter().copied())?;

        let (_dir, repo) = open_repo()?;
        let commit_during = CommitBeforeWriting {
            repo: repo.clone(),
            commit: {
                let db = db.db.clone();
                move || {
                    // Free slots and blobs, and use some of them again in the same and in new pages.
                    replace_rows(&db, table_id, (0..300).step_by(2), 300..350).unwrap();
                    replace_rows(&db, table_id, 300..310, [0, 2, 4]).unwrap();
                }
            },
        };
        let mut after = BTreeSet::from_iter((1..300).step_by(2));
        after.extend((310..350).chain([0, 2, 4]));

        assert_eq!(db.take_snapshot(&commit_during)?, Some(offset));
        assert_eq!(live_row_ids(&db, table_id)?, after);
        assert_eq!(restored_row_ids(&repo, offset, table_id)?, before);

        // The next snapshot has what was committed during the previous one.
        let next = db.take_snapshot(&repo)?.unwrap();
        assert_eq!(next, offset + 2);
        assert_eq!(restored_row_ids(&repo, next, table_id)?, after);
        assert_eq!(restored_row_ids(&repo, offset, table_id)?, before);
        Ok(())
    }

    #[test]
    fn requests_made_while_a_snapshot_is_being_taken_share_the_next_one() -> anyhow::Result<()> {
        let db = TestDB::in_memory()?;
        let table_id = create_table(&db)?;
        let first = replace_rows(&db, table_id, [], [0])?;

        // During each of the first two snapshots, a transaction commits and five more snapshots are requested.
        let (_dir, repo) = open_repo()?;
        let num_taken = Arc::new(AtomicU64::new(0));
        let worker = Arc::new(OnceLock::<SnapshotWorker>::new());
        let commit_during = CommitBeforeWriting {
            repo: repo.clone(),
            commit: {
                let (db, num_taken, worker) = (db.db.clone(), num_taken.clone(), worker.clone());
                move || {
                    let n = 1 + num_taken.fetch_add(1, Ordering::Relaxed);
                    if n <= 2 {
                        replace_rows(&db, table_id, [], [n]).unwrap();
                        (0..5).for_each(|_| worker.get().unwrap().request_snapshot());
                    }
                }
            },
        };

        let rt = tokio::runtime::Runtime::new()?;
        let _entered = rt.enter();
        let worker =
            worker.get_or_init(|| SnapshotWorker::new_tokio_current(Arc::new(commit_during), Compression::Disabled));
        let mut created = worker.subscribe();
        let mut wait_for = |offset| {
            rt.block_on(tokio::time::timeout(
                Duration::from_secs(60),
                created.wait_for(|created| *created == offset),
            ))
            .map(|res| res.map(drop))
        };

        db.set_snapshot_state(worker);
        worker.request_snapshot();
        wait_for(Some(first + 2))??;
        assert_eq!(
            BTreeSet::from_iter(repo.all_snapshots()?),
            BTreeSet::from_iter(first..=first + 2)
        );
        assert_eq!(restored_row_ids(&repo, first + 2, table_id)?, BTreeSet::from([0, 1, 2]));

        // Once a snapshot of another database is there, every request made before it has been handled.
        let other_db = TestDB::in_memory()?;
        let other_table_id = create_table(&other_db)?;
        let mut other_offset = 0;
        while other_offset <= first + 2 {
            other_offset = replace_rows(&other_db, other_table_id, [], [other_offset])?;
        }
        other_db.set_snapshot_state(worker);
        worker.request_snapshot();
        wait_for(Some(other_offset))??;
        assert_eq!(num_taken.load(Ordering::Relaxed), 4);
        Ok(())
    }

    #[test]
    fn each_snapshot_is_the_state_at_its_offset_while_transactions_keep_committing() -> anyhow::Result<()> {
        const NUM_ROWS: u64 = 200;
        const NUM_SNAPSHOTS: usize = 12;

        let db = TestDB::in_memory()?;
        let table_id = create_table(&db)?;
        let first_offset = replace_rows(&db, table_id, [], 0..NUM_ROWS)?;

        // The transaction at `first_offset + n` leaves the rows `n..n + NUM_ROWS`.
        let stop = AtomicBool::new(false);
        let (_dir, repo) = open_repo()?;
        let offsets = thread::scope(|scope| {
            scope.spawn(|| {
                for n in 1.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let offset = replace_rows(&db, table_id, [n - 1], [n - 1 + NUM_ROWS]).unwrap();
                    assert_eq!(offset, first_offset + n);
                }
            });
            let mut offsets = BTreeSet::new();
            let res = (|| {
                while offsets.len() < NUM_SNAPSHOTS {
                    let latest = offsets.last().copied();
                    let committed = db.with_read_only(Workload::ForTests, |tx| tx.tx_offset()).into_inner();
                    if latest.is_none_or(|latest| committed > latest + 1) {
                        offsets.extend(db.take_snapshot(&repo)?);
                    }
                }
                Ok::<_, anyhow::Error>(())
            })();
            stop.store(true, Ordering::Relaxed);
            res.map(|()| offsets)
        })?;

        for offset in offsets {
            let n = offset - first_offset;
            assert_eq!(
                restored_row_ids(&repo, offset, table_id)?,
                BTreeSet::from_iter(n..n + NUM_ROWS)
            );
        }
        Ok(())
    }

    #[test]
    fn a_snapshot_cut_off_while_being_written_leaves_the_previous_one_in_place() -> anyhow::Result<()> {
        let db = TestDB::in_memory()?;
        let table_id = create_table(&db)?;
        let (_dir, repo) = open_repo()?;

        let first = replace_rows(&db, table_id, [], 0..100)?;
        assert_eq!(db.take_snapshot(&repo)?, Some(first));

        // Write the objects of a snapshot, but do not finish it, as if the process died there.
        let second = replace_rows(&db, table_id, 0..50, 100..150)?;
        std::mem::forget(db.start_snapshot(&repo)?);

        assert!(repo.snapshot_dir_path(second).0.is_dir());
        assert_eq!(repo.latest_snapshot()?, Some(first));
        assert_eq!(restored_row_ids(&repo, first, table_id)?, BTreeSet::from_iter(0..100));

        // The database goes on, and later snapshots are complete.
        let third = replace_rows(&db, table_id, 50..60, [])?;
        assert_eq!(db.take_snapshot(&repo)?, Some(third));
        assert_eq!(restored_row_ids(&repo, third, table_id)?, BTreeSet::from_iter(60..150));
        Ok(())
    }
}
