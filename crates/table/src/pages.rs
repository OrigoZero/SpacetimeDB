//! Provides [`Pages`], a page manager dealing with [`Page`]s as a collection.

use crate::tiered::{BlobSet, EvictionPolicy};

use super::indexes::{Bytes, PageIndex, PageOffset, RowPointer};
use super::page::Page;
use super::page_pool::PagePool;
use super::table::BlobNumBytes;
use super::var_len::VarLenMembers;
use core::mem;
use spacetimedb_sats::layout::Size;
use spacetimedb_sats::memory_usage::MemoryUsage;
use std::collections::BTreeSet;
use std::sync::Arc;
use thiserror::Error;

#[derive(Error, Debug, PartialEq, Eq)]
pub enum Error {
    #[error("Attempt to allocate more than {} pages.", PageIndex::MAX.idx())]
    TooManyPages,
    #[error(transparent)]
    Page(#[from] super::page::Error),
}

/// A page of a [`Pages`], possibly shared with a [`CapturedPages`].
///
/// The page is behind the same number of pointers as in a `Vec<Box<Page>>`
/// for as long as no capture shares it.
#[derive(Debug)]
struct PageSlot {
    page: SlotPage,
    /// Has the page been borrowed mutably since it was last captured or restored from a snapshot?
    written: bool,
}

/// A page that a capture and its slot share.
///
/// The box keeps the reference count out of the page's own memory,
/// so capturing a page neither moves nor touches it.
#[allow(clippy::redundant_allocation)]
type SharedPage = Arc<Box<Page>>;

#[derive(Debug)]
enum SlotPage {
    /// The page belongs to the [`Pages`] alone.
    Owned(Box<Page>),
    /// The page was handed to a [`CapturedPages`], which may still hold it.
    ///
    /// The reference count lives outside of the [`Page`],
    /// so capturing a page does not touch the page's own memory,
    /// which may be cold or even swapped out.
    Captured(SharedPage),
}

impl PageSlot {
    /// Returns a slot holding a `page` the last snapshot does not have.
    fn new_written(page: Box<Page>) -> Self {
        Self {
            page: SlotPage::Owned(page),
            written: true,
        }
    }

    /// Returns a slot holding a `page` that was just read from a snapshot.
    fn new_restored(page: Box<Page>) -> Self {
        Self {
            page: SlotPage::Owned(page),
            written: false,
        }
    }

    #[inline]
    fn get(&self) -> &Page {
        match &self.page {
            SlotPage::Owned(page) => page,
            SlotPage::Captured(page) => page,
        }
    }

    /// Returns the page for mutation, first replacing it by a copy if a capture still holds it.
    #[inline]
    fn get_mut(&mut self) -> &mut Page {
        self.written = true;
        if let SlotPage::Captured(page) = &mut self.page {
            Self::unshare(page);
        }
        match &mut self.page {
            SlotPage::Owned(page) => page,
            SlotPage::Captured(page) => Arc::get_mut(page).expect("`unshare` left the page with a single owner"),
        }
    }

    #[cold]
    fn unshare(page: &mut SharedPage) {
        if Arc::get_mut(page).is_none() {
            *page = Arc::new(page.boxed_copy());
        }
    }

    /// Shares the page with a capture.
    fn capture(self) -> (Self, CapturedPage) {
        let page = match self.page {
            SlotPage::Owned(page) => Arc::new(page),
            SlotPage::Captured(page) => page,
        };
        let captured = CapturedPage {
            page: page.clone(),
            written: self.written,
        };
        let slot = Self {
            page: SlotPage::Captured(page),
            written: false,
        };
        (slot, captured)
    }

    /// Takes the page back from a capture that no longer holds it.
    fn release(self) -> Self {
        let page = match self.page {
            SlotPage::Captured(page) => Arc::try_unwrap(page).map_or_else(SlotPage::Captured, SlotPage::Owned),
            owned => owned,
        };
        Self { page, ..self }
    }

    /// Returns the page, or `None` if a capture still holds it.
    fn into_page(self) -> Option<Box<Page>> {
        match self.page {
            SlotPage::Owned(page) => Some(page),
            SlotPage::Captured(page) => Arc::into_inner(page),
        }
    }

    /// Returns the page, or a copy of it if a capture still holds it.
    fn into_page_or_copy(self) -> Box<Page> {
        match self.page {
            SlotPage::Owned(page) => page,
            SlotPage::Captured(page) => Arc::try_unwrap(page).unwrap_or_else(|page| page.boxed_copy()),
        }
    }
}

impl PartialEq for PageSlot {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for PageSlot {}

impl MemoryUsage for PageSlot {
    fn heap_usage(&self) -> usize {
        size_of::<Page>() + self.get().heap_usage()
    }
}

/// The pages of a [`Pages`] as they were when [`Pages::capture`] was called.
///
/// The pages are shared with the [`Pages`] they came from.
/// A page the live side writes to while it is held here is copied first, by the writer.
/// Dropping a [`CapturedPage`] lets the live side write to that page in place again.
///
/// Like in the [`Pages`], a `None` is a page that has been freed.
pub(crate) type CapturedPages = Vec<Option<CapturedPage>>;

/// A single page of a [`CapturedPages`].
pub(crate) struct CapturedPage {
    page: SharedPage,
    written: bool,
}

impl CapturedPage {
    /// Was the page written to between the previous capture, or the restore from a snapshot, and this capture?
    ///
    /// Such pages are the ones most likely to be written to again.
    pub(crate) fn is_recently_written(&self) -> bool {
        self.written
    }
}

impl core::ops::Deref for CapturedPage {
    type Target = Page;

    fn deref(&self) -> &Page {
        &self.page
    }
}

/// A manager of [`Page`]s.
#[derive(Default, Debug, PartialEq, Eq)]
pub struct Pages {
    /// The collection of pages under management.
    ///
    /// A `None` here is a page that was previously allocated and then became empty during [`Self::delete_row`].
    pages: Vec<Option<PageSlot>>,
    /// Indexes into [`self.pages`](Self::pages) which hold `None`, where newly-allocated pages can be inserted.
    ///
    /// When freeing a page other than the last one, resulting in a `None` in [`self.pages`](Self::pages),
    /// we'll insert the freed page's [`PageIndex`] into this set.
    /// When allocating a new page, we'll use [`BTreeSet::pop_first`] to insert it into the lowest-available [`PageIndex`].
    ///
    /// Using a `BTreeSet` and popping the lowest item means that, over time,
    /// datastores can converge on a dense sequence of pages.
    /// This assumes that deletes are distributed randomly.
    /// Low-indexed pages will be quickly replaced, while high-indexed pages will remain vacant for longer.
    pub(crate) free_page_slots: BTreeSet<PageIndex>,
    /// The set of pages that aren't yet full,
    /// sorted by the number of var-len granules available in each page.
    ///
    /// Used during insertion to locate a page with enough space to store a given row.
    ///
    /// The first value in the tuple is [`Page::available_var_len_granules`], and the second value is the page index.
    ///
    /// Pages for which [`Page::is_full`] is true are not stored.
    ///
    /// If multiple pages have the same number of granules available, they are then sorted by `PageIndex`.
    /// This maintains a deterministic sort order,
    /// so that replaying the same set of operations on multiple datastores
    /// will always result in the same layout of rows in pages,
    /// regardless of when those datastores were (re)started prior to or during the sequence of operations.
    pub(crate) non_full_pages: BTreeSet<(usize, PageIndex)>,
}

impl MemoryUsage for Pages {
    fn heap_usage(&self) -> usize {
        let Self {
            pages,
            free_page_slots,
            non_full_pages,
        } = self;
        pages.heap_usage() + free_page_slots.heap_usage() + non_full_pages.heap_usage()
    }
}

impl Pages {
    pub fn get(&self, page_index: PageIndex) -> Option<&Page> {
        self.pages
            .get(page_index.idx())
            .and_then(|page_slot| page_slot.as_ref())
            .map(PageSlot::get)
    }

    pub fn get_mut(&mut self, page_index: PageIndex) -> Option<&mut Page> {
        self.pages
            .get_mut(page_index.idx())
            .and_then(|page_slot| page_slot.as_mut())
            .map(PageSlot::get_mut)
    }

    /// Returns the number of page slots, including those of freed pages.
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// Returns whether there are no page slots.
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Captures all pages as they are now, sharing them with the returned [`CapturedPages`].
    ///
    /// Takes time linear in the number of pages, and neither reads nor copies any of them.
    pub(crate) fn capture(&mut self) -> CapturedPages {
        let mut captured = Vec::with_capacity(self.pages.len());
        self.pages = mem::take(&mut self.pages)
            .into_iter()
            .map(|slot| {
                let (slot, page) = slot.map(PageSlot::capture).unzip();
                captured.push(page);
                slot
            })
            .collect();
        captured
    }

    /// Takes back the pages shared by [`Self::capture`] that are no longer held by a capture,
    /// so that reaching them takes one pointer less.
    pub(crate) fn release_captured(&mut self) {
        self.pages = mem::take(&mut self.pages)
            .into_iter()
            .map(|slot| slot.map(PageSlot::release))
            .collect();
    }

    /// Is there space to allocate another page?
    pub fn can_allocate_new_page(&self) -> Result<PageIndex, Error> {
        let new_idx = self.len();
        if new_idx <= PageIndex::MAX.idx() {
            Ok(PageIndex(new_idx as _))
        } else {
            Err(Error::TooManyPages)
        }
    }

    /// The number of present pages in `self`, i.e. those which have been allocated and not since freed.
    pub fn num_present_pages(&self) -> usize {
        self.pages
            .len()
            .checked_sub(self.free_page_slots.len())
            .expect("pages len to be greater than number of free slots")
    }

    /// Remove all pages without shrinking the page-index space.
    ///
    /// I.e., mark all pages as absent (`None`).
    ///
    /// The `recycle` closure is called for each page, so page allocations can
    /// be put into the shared page pool or resident cache.
    /// It gets `None` for a page that a [`CapturedPages`] still holds.
    pub(crate) fn clear(&mut self, mut recycle: impl FnMut(PageIndex, Option<Box<Page>>)) {
        self.non_full_pages.clear();
        for (index, slot) in self.pages.iter_mut().enumerate() {
            let index = PageIndex(index as _);
            if let Some(page) = slot.take() {
                assert!(self.free_page_slots.insert(index));
                recycle(index, page.into_page());
            } else {
                assert!(self.free_page_slots.contains(&index));
            }
        }
        assert_eq!(self.free_page_slots.len(), self.pages.len());
    }

    /// Free the page at `page_index`, which must be present and hold no rows.
    ///
    /// Returns the page for reuse, or `None` if a [`CapturedPages`] still holds it.
    pub(crate) fn free_empty_page(&mut self, page_index: PageIndex) -> Option<Box<Page>> {
        let page = self.get(page_index).expect("page to free to have been present");

        assert_eq!(page.num_rows(), 0);

        let free_granules = page.available_var_len_granules();

        let removed_from_non_full = self.non_full_pages.remove(&(free_granules, page_index));
        assert!(removed_from_non_full);

        let page = self.pages[page_index.idx()].take().unwrap();

        let newly_inserted_into_free_pages_set = self.free_page_slots.insert(page_index);

        assert!(newly_inserted_into_free_pages_set);
        page.into_page()
    }

    pub(crate) fn next_page_index(&self) -> Result<PageIndex, Error> {
        self.free_page_slots
            .first()
            .copied()
            .map(Ok)
            .unwrap_or_else(|| self.can_allocate_new_page())
    }

    #[inline]
    pub(crate) fn install_page(&mut self, index: PageIndex, page: Box<Page>) {
        if index.idx() == self.pages.len() {
            self.pages.push(Some(PageSlot::new_written(page)));
        } else {
            assert!(self.pages[index.idx()].is_none());
            self.free_page_slots.remove(&index);
            self.pages[index.idx()] = Some(PageSlot::new_written(page));
        }
    }

    pub(crate) fn find_non_full_page(&self, fixed_row_size: Size, granules: usize) -> Option<PageIndex> {
        self.non_full_pages
            .range((granules, PageIndex(0))..)
            .find_map(|&(_, index)| {
                self.get(index)
                    .unwrap()
                    .has_space_for_row(fixed_row_size, granules)
                    .then_some(index)
            })
    }

    pub(crate) fn take_non_full_page(&mut self, fixed_row_size: Size, granules: usize) -> Option<PageIndex> {
        let index = self.find_non_full_page(fixed_row_size, granules)?;
        self.non_full_pages
            .remove(&(self.get(index).unwrap().available_var_len_granules(), index));
        Some(index)
    }

    pub(crate) fn with_page_mut<T>(
        &mut self,
        index: PageIndex,
        fixed_row_size: Size,
        f: impl FnOnce(&mut Page) -> T,
    ) -> T {
        self.with_updating_non_full_pages(index, fixed_row_size, |pages| f(pages.get_mut(index).unwrap()))
    }

    /// Get a reference to fixed-len row data.
    ///
    /// Used in benchmarks.
    /// Higher-level code paths are expected to go through [`super::de::read_row_from_pages`].
    #[doc(hidden)] // Used in benchmarks.
    pub fn get_fixed_len_row(&self, row: RowPointer, fixed_row_size: Size) -> &Bytes {
        self.get(row.page_index())
            .expect("`get_fixed_len_row` of row in not-present page")
            .get_row_data(row.page_offset(), fixed_row_size)
    }

    /// Allocates one additional page,
    /// returning an error if the new number of pages would overflow `PageIndex::MAX`.
    ///
    /// The new page is initially empty, but is not added to the non-full set.
    /// Callers should call [`Pages::record_page_non_full`] after operating on the new page.
    fn allocate_new_page(&mut self, pool: &PagePool, fixed_row_size: Size) -> Result<PageIndex, Error> {
        if let Some(idx) = self.free_page_slots.pop_first() {
            // If `self` contains holes from previously-freed pages,
            // fill the lowest-`PageIndex` such hole.
            let page = pool.take_with_fixed_row_size(fixed_row_size);
            self.pages[idx.idx()] = Some(PageSlot::new_written(page));
            Ok(idx)
        } else {
            // If `self` is currently dense, try to put the new page at the end.
            let new_idx = self.can_allocate_new_page()?;

            let page = pool.take_with_fixed_row_size(fixed_row_size);
            self.pages.push(Some(PageSlot::new_written(page)));

            Ok(new_idx)
        }
    }

    /// Call `f` with a reference to a page which satisfies
    /// `page.has_space_for_row(fixed_row_size, num_var_len_granules)`.
    pub fn with_page_to_insert_row<Res>(
        &mut self,
        pool: &PagePool,
        fixed_row_size: Size,
        num_var_len_granules: usize,
        f: impl FnOnce(&mut Page) -> Res,
    ) -> Result<(PageIndex, Res), Error> {
        let page_index = self.find_page_with_space_for_row(pool, fixed_row_size, num_var_len_granules)?;
        let res = f(self
            .get_mut(page_index)
            .expect("page returned by `find_page_with_space_for_row` to be present in `self.pages`"));
        self.record_page_non_full(page_index, fixed_row_size);
        Ok((page_index, res))
    }

    /// Find a page with sufficient available space to store a row of size `fixed_row_size`
    /// containing `num_var_len_granules` granules of var-len data.
    ///
    /// Retrieving a page in this way will remove it from the non-full set.
    /// After performing an insertion, the caller should use [`Pages::record_page_non_full`]
    /// to restore the page to the non-full set.
    fn find_page_with_space_for_row(
        &mut self,
        pool: &PagePool,
        fixed_row_size: Size,
        num_var_len_granules: usize,
    ) -> Result<PageIndex, Error> {
        if let Some((page_num_free_granules, page_idx)) = self
            .non_full_pages
            .range((num_var_len_granules, PageIndex(0))..)
            .copied()
            .find(|(_, page_idx)| {
                self.get(*page_idx)
                    .expect("page in `self.non_full_pages` to be present in `self.pages`")
                    .has_space_for_row(fixed_row_size, num_var_len_granules)
            })
        {
            self.non_full_pages.remove(&(page_num_free_granules, page_idx));
            return Ok(page_idx);
        }

        self.allocate_new_page(pool, fixed_row_size)
    }

    /// Superseded by `write_av_to_pages`, but exposed for benchmarking
    /// when we want to avoid the overhead of traversing `AlgebraicType`.
    ///
    /// Inserts a row with fixed parts in `fixed_len` and variable parts in `var_len`.
    /// The `fixed_len.len()` is equal to `fixed_row_size`.
    ///
    /// # Safety
    ///
    /// - `var_len_visitor` must be suitable for visiting var-len refs in `fixed_row`.
    /// - `fixed_row.len()` matches the row type size exactly.
    /// - `fixed_row.len()` is consistent
    ///   with what has been passed to the manager in all other ops
    ///   and must be consistent with the `var_len_visitor` the manager was made with.
    // TODO(bikeshedding): rename to make purpose as bench interface clear?
    pub unsafe fn insert_row(
        &mut self,
        pool: &PagePool,
        var_len_visitor: &impl VarLenMembers,
        fixed_row_size: Size,
        fixed_len: &Bytes,
        var_len: &[&[u8]],
        blob_store: &mut BlobSet,
    ) -> Result<(PageIndex, PageOffset), Error> {
        debug_assert!(fixed_len.len() == fixed_row_size.len());

        match self.with_page_to_insert_row(
            pool,
            fixed_row_size,
            Page::total_granules_required_for_objects(var_len),
            |page| {
                // This insertion can never fail, as we know that the page has sufficient space from `find_page_with_space_for_row`.
                //
                // SAFETY:
                // - Caller promised that `var_len_visitor`
                //   is suitable for visiting var-len refs in `fixed_row`
                //   and that `fixed_row.len()` matches the row type size exactly.
                //
                // - Caller promised that `fixed_row.len()` is consistent
                //   with what has been passed to the manager in all other ops.
                //   This entails that `fixed_row.len()` is consistent with `page`.
                unsafe { page.insert_row(fixed_len, var_len, var_len_visitor, blob_store, EvictionPolicy::Never) }
            },
        )? {
            (page, Ok(offset)) => Ok((page, offset)),
            (_, Err(e)) => Err(e.into()),
        }
    }

    /// Free the row that is pointed to by `row_ptr`,
    /// marking its fixed-len storage
    /// and var-len storage granules as available for re-use.
    ///
    /// # Safety
    ///
    /// The `row_ptr` must point to a valid row in this page manager,
    /// of `fixed_row_size` bytes for the fixed part.
    ///
    /// The `fixed_row_size` must be consistent
    /// with what has been passed to the manager in all other operations
    /// and must be consistent with the `var_len_visitor` the manager was made with.
    pub unsafe fn delete_row(
        &mut self,
        var_len_visitor: &impl VarLenMembers,
        fixed_row_size: Size,
        row_ptr: RowPointer,
        blob_store: &mut BlobSet,
    ) -> BlobNumBytes {
        let page_index = row_ptr.page_index();

        self.with_updating_non_full_pages(page_index, fixed_row_size, |this| {
            let page = this
                .get_mut(page_index)
                .expect("page containing `row_ptr` with validity safety invariant to be present");

            // SAFETY:
            // - `row_ptr.page_offset()` does point to a valid row in this page
            //   as the caller promised that `row_ptr` points to a valid row in `self`.
            //
            // - `fixed_row_size` is consistent with the size in bytes of the fixed part of the row.
            //   The size is also conistent with `var_len_visitor`.
            unsafe {
                page.delete_row(
                    row_ptr.page_offset(),
                    fixed_row_size,
                    var_len_visitor,
                    blob_store,
                    EvictionPolicy::Never,
                )
            }
        })
    }

    /// Collect information about the page `self[page_index]` sufficient to update [`Self::non_full_pages`],
    /// then run `body` to update the page, and finally update [`Self::non_full_pages`] for its new fullness and capacity.
    ///
    /// `body` should not update any pages other than the one identified by `page_index`.
    ///
    /// If `page_index` does not refer to a present page, i.e. `self.pages[page_index.idx]` is `None`,
    /// this method will panic.
    fn with_updating_non_full_pages<Ret>(
        &mut self,
        page_index: PageIndex,
        fixed_row_size: Size,
        body: impl FnOnce(&mut Self) -> Ret,
    ) -> Ret {
        let page = self
            .get(page_index)
            .expect("page to be present in `with_updating_non_full_pages`");

        let full_before = page.is_full(fixed_row_size);
        let available_granules_before = page.available_var_len_granules();

        let ret = body(self);

        self.update_page_non_full(available_granules_before, full_before, page_index, fixed_row_size);

        ret
    }

    /// Update [`Self::non_full_pages`] to change the number of var-len granules available in the page at `self[page_index]`,
    /// first deleting any old entry and then re-inserting the new entry.
    ///
    /// The entry for `page` in `self.non_full_granules` should not have been deleted prior to calling this method.
    /// If the entry has already been deleted or was never present, instead use [`Self::record_page_non_full`].
    ///
    /// `available_granules_before` should be the previous count from [`Page::available_var_len_granules`],
    /// prior to whatever operation made space available in the page.
    /// This is necessary because `non_full_pages` is a `BTreeSet` sorted by `(available_granules, page_index)`,
    /// so locating the `page_index` without the `available_granules` would be slow.
    ///
    /// `full_before` should be the result of [`Page::is_full`] prior to whatever operation made space available in the page.
    /// This is necessary because `non_full_pages` does not store full pages (as the name implies),
    /// so we should not attempt to delete the previous entry if the page was previously full.
    fn update_page_non_full(
        &mut self,
        available_granules_before: usize,
        full_before: bool,
        page_index: PageIndex,
        fixed_row_size: Size,
    ) {
        if full_before {
            debug_assert!(!self.non_full_pages.remove(&(available_granules_before, page_index)));
        } else {
            let _prev = self.non_full_pages.remove(&(available_granules_before, page_index));
            debug_assert!(_prev);
        }

        self.record_page_non_full(page_index, fixed_row_size);
    }

    /// Record the number of available var-len granules in the page at `self[page_index]` into [`Self::non_full_pages`].
    ///
    /// Prior to calling this function, there must not be an entry for `page_index` in [`Self::non_full_pages`].
    ///
    /// The page must still be present, that is, `self.pages[page_index.idx()]` must be `Some`.
    /// Otherwise this method will panic.
    pub(crate) fn record_page_non_full(&mut self, page_index: PageIndex, fixed_row_size: Size) {
        debug_assert!(!self.non_full_pages.iter().any(|(_, idx)| *idx == page_index));

        let page = self
            .get(page_index)
            .expect("page to be present when recording its fullness");
        let available_granules = page.available_var_len_granules();

        if !page.is_full(fixed_row_size) {
            self.non_full_pages.insert((available_granules, page_index));
        }
    }

    /// Set this [`Pages`]' contents to be the `pages`.
    ///
    /// Used when restoring from a snapshot.
    ///
    /// Each page in the `pages` must be consistent with the schema for this [`Pages`],
    /// i.e. the schema for the [`crate::table::Table`] which contains `self`.
    ///
    /// Should only ever be called when `self.is_empty()`.
    ///
    /// Also populates `self.non_full_pages`.
    pub fn set_contents(&mut self, pages: Vec<Option<Box<Page>>>, fixed_row_size: Size) {
        debug_assert!(self.is_empty());
        self.non_full_pages = pages
            .iter()
            .enumerate()
            .filter_map(|(idx, page)| {
                page.as_ref().and_then(|page| {
                    (!page.is_full(fixed_row_size)).then_some((page.available_var_len_granules(), PageIndex(idx as _)))
                })
            })
            .collect();
        self.free_page_slots = pages
            .iter()
            .enumerate()
            .filter_map(|(idx, page)| page.is_none().then_some(PageIndex(idx as _)))
            .collect();
        self.pages = pages.into_iter().map(|page| page.map(PageSlot::new_restored)).collect();
    }

    /// Consumes the page manager, returning the page in each slot, or `None` if it was freed.
    ///
    /// Pages that a [`CapturedPages`] still holds are copied.
    pub(crate) fn into_page_slots(self) -> impl Iterator<Item = Option<Box<Page>>> {
        self.pages.into_iter().map(|slot| slot.map(PageSlot::into_page_or_copy))
    }

    /// Consumes the page manager, returning the page in each slot for reuse,
    /// or `None` if it was freed or if a [`CapturedPages`] still holds it.
    pub(crate) fn into_reusable_page_slots(self) -> impl Iterator<Item = Option<Box<Page>>> {
        self.pages.into_iter().map(|slot| slot.and_then(PageSlot::into_page))
    }

    /// Consumes the page manager, returning all the pages it held,
    /// except for those a [`CapturedPages`] still holds.
    ///
    /// Indexes in the iterator will not necessarily correspond to the pages' `PageIndex`es.
    pub fn into_page_iter(self) -> impl Iterator<Item = Box<Page>> {
        self.into_reusable_page_slots().flatten()
    }

    /// Iterate over only those pages in `self` that are present.
    ///
    /// Indexes in the iterator will not necessarily correspond to the pages' `PageIndex`es.
    /// `pages.iter_present_pages().enumerate()` does not yield the correct `PageIndex`es for the yielded pages.
    /// Use [`Self::iter_present_pages_with_page_index`] for a version that also yields correct `PageIndex`es.
    pub fn iter_present_pages(&self) -> impl Iterator<Item = &Page> {
        self.pages.iter().flatten().map(PageSlot::get)
    }

    /// Iterate over only those pages in `self` that are present, paired with their `PageIndex`es.
    pub fn iter_present_pages_with_page_index(&self) -> impl Iterator<Item = (PageIndex, &Page)> {
        self.pages
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| slot.as_ref().map(|slot| (PageIndex(idx as u64), slot.get())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{page::tests::u64_row_size, var_len::AlignedVarLenOffsets};
    use spacetimedb_sats::bsatn;

    const VISITOR: AlignedVarLenOffsets<'_> = AlignedVarLenOffsets::from_offsets(&[]);

    fn insert(pages: &mut Pages, pool: &PagePool, val: u64) -> (PageIndex, PageOffset) {
        unsafe {
            pages.insert_row(
                pool,
                &VISITOR,
                u64_row_size(),
                &val.to_le_bytes(),
                &[],
                &mut BlobSet::new_for_test(),
            )
        }
        .unwrap()
    }

    /// Returns `num_pages` full pages.
    fn full_pages(num_pages: usize) -> Pages {
        let pool = PagePool::new_for_test();
        let mut pages = Pages::default();
        for val in 0.. {
            insert(&mut pages, &pool, val);
            if pages.len() == num_pages && pages.non_full_pages.is_empty() {
                break;
            }
        }
        pages
    }

    fn delete_row(pages: &mut Pages, page: usize, row: usize) {
        let ptr = RowPointer::new(
            false,
            PageIndex(page as u64),
            PageOffset((row * u64_row_size().len()) as u16),
            crate::indexes::SquashedOffset::COMMITTED_STATE,
        );
        unsafe { pages.delete_row(&VISITOR, u64_row_size(), ptr, &mut BlobSet::new_for_test()) };
    }

    fn page(pages: &Pages, idx: u64) -> &Page {
        pages.get(PageIndex(idx)).unwrap()
    }

    fn live(pages: &Pages) -> Vec<*const Page> {
        pages.iter_present_pages().map(|page| page as *const Page).collect()
    }

    fn bytes(page: &Page) -> Vec<u8> {
        bsatn::to_vec(page).unwrap()
    }

    #[test]
    fn a_write_copies_only_a_page_a_capture_still_holds() {
        let mut pages = full_pages(3);
        let before = live(&pages);
        let contents: Vec<_> = pages.iter_present_pages().map(bytes).collect();

        let mut captured: Vec<CapturedPage> = pages.capture().into_iter().flatten().collect();
        assert_eq!(live(&pages), before);
        assert_eq!(
            Vec::from_iter(captured.iter().map(|page| &**page as *const Page)),
            before
        );

        // The capture is done with the first page, so a write to it goes to the same memory.
        drop(captured.remove(0));
        delete_row(&mut pages, 0, 0);
        assert_eq!(page(&pages, 0).num_rows(), page(&pages, 2).num_rows() - 1);
        assert_eq!(live(&pages), before);

        // The second is still held, so the first write to it copies it, and the second write does not.
        delete_row(&mut pages, 1, 0);
        let after = live(&pages);
        assert_ne!(after[1], before[1]);
        assert_eq!(after[2], before[2]);
        delete_row(&mut pages, 1, 1);
        assert_eq!(live(&pages), after);

        // The capture did not see any of the writes.
        assert_eq!(Vec::from_iter(captured.iter().map(|page| bytes(page))), contents[1..]);

        drop(captured);
        pages.release_captured();
        assert_eq!(live(&pages), after);
        let is_owned = |slot: &Option<PageSlot>| matches!(slot.as_ref().unwrap().page, SlotPage::Owned(_));
        assert!(pages.pages.iter().all(is_owned));
        assert_eq!(pages.into_page_iter().count(), 3);
    }

    #[test]
    fn a_hash_computed_by_a_capture_is_kept_until_the_page_is_written_to() {
        let mut pages = full_pages(2);
        assert!(pages.iter_present_pages().all(|page| page.unmodified_hash().is_none()));

        let hashes: Vec<_> = pages
            .capture()
            .into_iter()
            .map(|page| page.unwrap().save_or_get_content_hash())
            .collect();
        assert_eq!(
            Vec::from_iter(pages.iter_present_pages().map(|page| *page.unmodified_hash().unwrap())),
            hashes
        );

        delete_row(&mut pages, 0, 0);
        assert_eq!(page(&pages, 0).unmodified_hash(), None);
        assert_eq!(page(&pages, 1).unmodified_hash(), Some(&hashes[1]));
    }

    #[test]
    fn a_capture_tells_which_pages_were_written_since_the_last_one() {
        let mut pages = full_pages(3);
        let written = |pages: &mut Pages| -> Vec<_> {
            let captured = pages.capture().into_iter();
            captured.map(|page| page.unwrap().is_recently_written()).collect()
        };
        assert_eq!(written(&mut pages), [true, true, true]);
        delete_row(&mut pages, 1, 0);
        assert_eq!(written(&mut pages), [false, true, false]);
        assert_eq!(written(&mut pages), [false, false, false]);

        let restored = pages.into_page_iter().map(Some).collect();
        let mut pages = Pages::default();
        pages.set_contents(restored, u64_row_size());
        assert_eq!(written(&mut pages), [false, false, false]);
    }

    #[test]
    fn captures_overlap_and_outlive_the_pages() {
        let mut pages = full_pages(1);
        let first_contents = bytes(page(&pages, 0));
        let first = pages.capture();
        delete_row(&mut pages, 0, 0);
        let second_contents = bytes(page(&pages, 0));
        let second = pages.capture();
        delete_row(&mut pages, 0, 1);
        assert_eq!(pages.into_page_iter().count(), 1);

        let contents =
            |captured: CapturedPages| Vec::from_iter(captured.iter().map(|page| bytes(page.as_ref().unwrap())));
        assert_eq!(contents(first), [first_contents]);
        assert_eq!(contents(second), [second_contents]);
    }

    /// Leaves a table of three pages with its middle page empty but present.
    fn empty_middle_page() -> (Pages, usize) {
        let mut pages = full_pages(3);
        let rows = page(&pages, 1).num_rows();
        for row in 0..rows {
            delete_row(&mut pages, 1, row);
        }
        (pages, rows)
    }

    #[test]
    fn a_freed_page_is_reused_only_once_no_capture_holds_it() {
        let (mut pages, _) = empty_middle_page();
        let contents = bytes(page(&pages, 1));

        // Not captured, so the page is there to be reused, and later captures have a hole in its place.
        assert!(pages.free_empty_page(PageIndex(1)).is_some());
        assert_eq!(
            Vec::from_iter(pages.capture().iter().map(|page| page.is_some())),
            [true, false, true]
        );

        let (mut pages, _) = empty_middle_page();
        let captured = pages.capture();
        assert!(pages.free_empty_page(PageIndex(1)).is_none());
        assert_eq!(pages.num_present_pages(), 2);
        // A new page goes to the free slot, and the capture still has the old one.
        let pool = PagePool::new_for_test();
        assert_eq!(insert(&mut pages, &pool, 42).0, PageIndex(1));
        assert_eq!(bytes(captured[1].as_ref().unwrap()), contents);
        drop(captured);

        let captured = pages.capture();
        let mut reused = 0;
        pages.clear(|_, page| reused += page.is_some() as usize);
        assert_eq!((reused, pages.num_present_pages()), (0, 0));
        assert_eq!(captured.iter().flatten().count(), 3);
    }

    #[test]
    fn pages_taken_over_while_captured_are_copied() {
        let mut pages = full_pages(2);
        let before = live(&pages);
        let mut captured = pages.capture();
        captured[0] = None;

        let slots: Vec<_> = pages.into_page_slots().map(Option::unwrap).collect();
        assert_eq!(&*slots[0] as *const Page, before[0]);
        assert_ne!(&*slots[1] as *const Page, before[1]);
        assert_eq!(bytes(&slots[1]), bytes(captured[1].as_ref().unwrap()));
    }
}
