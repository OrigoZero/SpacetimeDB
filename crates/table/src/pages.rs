//! Provides [`Pages`], a page manager dealing with [`Page`]s as a collection.

use super::blob_store::{BlobHash, BlobStore};
use super::indexes::{Bytes, PageIndex, PageOffset, RowPointer};
use super::page::Page;
use super::page_pool::PagePool;
use super::table::BlobNumBytes;
use super::var_len::VarLenMembers;
use core::mem;
use core::ops::{ControlFlow, Index, IndexMut};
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

impl Index<PageIndex> for Pages {
    type Output = Page;

    fn index(&self, pi: PageIndex) -> &Self::Output {
        self.pages[pi.idx()].get()
    }
}

impl IndexMut<PageIndex> for Pages {
    fn index_mut(&mut self, pi: PageIndex) -> &mut Self::Output {
        self.pages[pi.idx()].get_mut()
    }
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
pub struct CapturedPages {
    pages: Vec<CapturedPage>,
}

impl CapturedPages {
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }
}

impl IntoIterator for CapturedPages {
    type Item = CapturedPage;
    type IntoIter = std::vec::IntoIter<CapturedPage>;

    /// Yields the pages in the order the table holds them.
    fn into_iter(self) -> Self::IntoIter {
        self.pages.into_iter()
    }
}

/// A single page of a [`CapturedPages`].
pub struct CapturedPage {
    page: SharedPage,
    written: bool,
}

impl CapturedPage {
    /// Was the page written to between the previous capture, or the restore from a snapshot, and this capture?
    ///
    /// Such pages are the ones most likely to be written to again.
    pub fn is_recently_written(&self) -> bool {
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
    pages: Vec<PageSlot>,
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
    non_full_pages: BTreeSet<(usize, PageIndex)>,
}

impl MemoryUsage for Pages {
    fn heap_usage(&self) -> usize {
        let Self { pages, non_full_pages } = self;
        pages.heap_usage() + non_full_pages.heap_usage()
    }
}

impl Pages {
    #[cfg(test)]
    pub(crate) fn assert_non_full_pages_consistent(&self, fixed_row_size: Size) {
        let mut seen_page_indexes = BTreeSet::new();
        for &(_, page_index) in &self.non_full_pages {
            assert!(
                seen_page_indexes.insert(page_index),
                "page {:?} appears multiple times in non_full_pages",
                page_index
            );
        }

        for (idx, page) in self.iter().enumerate() {
            let page_index = PageIndex(idx as u64);
            let is_full = page.is_full(fixed_row_size);
            let available_granules = page.available_var_len_granules();
            let entries_for_page: Vec<_> = self
                .non_full_pages
                .iter()
                .copied()
                .filter(|&(_, idx)| idx == page_index)
                .collect();

            if is_full {
                assert!(
                    entries_for_page.is_empty(),
                    "page {:?} has 0 available var-len granules but appears in non_full_pages as {:?}",
                    page_index,
                    entries_for_page
                );
            } else {
                assert_eq!(
                    entries_for_page,
                    vec![(available_granules, page_index)],
                    "page {:?} has {} available var-len granules but non_full_pages has {:?}",
                    page_index,
                    available_granules,
                    entries_for_page
                );
            }
        }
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

    /// Get a mutable reference to a `Page`.
    ///
    /// Used in benchmarks.
    pub fn get_page_mut(&mut self, page: PageIndex) -> &mut Page {
        &mut self[page]
    }

    /// Returns the number of pages.
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// Returns whether there are no pages.
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Returns the page at `idx`, if there is one.
    pub fn get(&self, idx: usize) -> Option<&Page> {
        self.pages.get(idx).map(PageSlot::get)
    }

    /// Iterates over the pages in order.
    pub fn iter(&self) -> impl Iterator<Item = &Page> {
        self.pages.iter().map(PageSlot::get)
    }

    /// Captures all pages as they are now, sharing them with the returned [`CapturedPages`].
    ///
    /// Takes time linear in the number of pages, and neither reads nor copies any of them.
    pub fn capture(&mut self) -> CapturedPages {
        let mut captured = Vec::with_capacity(self.pages.len());
        self.pages = mem::take(&mut self.pages)
            .into_iter()
            .map(|slot| {
                let (slot, page) = slot.capture();
                captured.push(page);
                slot
            })
            .collect();
        CapturedPages { pages: captured }
    }

    /// Takes back the pages shared by [`Self::capture`] that are no longer held by a capture,
    /// so that reaching them takes one pointer less.
    pub fn release_captured(&mut self) {
        self.pages = mem::take(&mut self.pages).into_iter().map(PageSlot::release).collect();
    }

    /// Make all pages within `self` clear,
    /// deleting all rows.
    #[doc(hidden)] // Used in benchmarks.
    pub fn clear(&mut self) {
        // Clear every page.
        for page in &mut self.pages {
            page.get_mut().clear();
        }
        // Mark every page non-full.
        self.non_full_pages = (0..self.pages.len())
            // We could probably compute the number of available granules once and use it for all pages,
            // rather than calling the method on each page,
            // but we'd have to do some amount of reasoning to demonstrate it was correct
            // based on the definition of `Page::clear`,
            // and why bother?
            .map(|idx| {
                (
                    self.pages[idx].get().available_var_len_granules(),
                    PageIndex(idx as u64),
                )
            })
            .collect();
    }

    /// Get a reference to fixed-len row data.
    ///
    /// Used in benchmarks.
    /// Higher-level code paths are expected to go through [`super::de::read_row_from_pages`].
    #[doc(hidden)] // Used in benchmarks.
    pub fn get_fixed_len_row(&self, row: RowPointer, fixed_row_size: Size) -> &Bytes {
        self[row.page_index()].get_row_data(row.page_offset(), fixed_row_size)
    }

    /// Allocates one additional page,
    /// returning an error if the new number of pages would overflow `PageIndex::MAX`.
    ///
    /// The new page is initially empty, but is not added to the non-full set.
    /// Callers should call [`Pages::record_page_non_full`] after operating on the new page.
    fn allocate_new_page(&mut self, pool: &PagePool, fixed_row_size: Size) -> Result<PageIndex, Error> {
        let new_idx = self.can_allocate_new_page()?;

        let page = pool.take_with_fixed_row_size(fixed_row_size);
        self.pages.push(PageSlot::new_written(page));

        Ok(new_idx)
    }

    /// Reserve a new, initially empty page.
    pub fn reserve_empty_page(&mut self, pool: &PagePool, fixed_row_size: Size) -> Result<PageIndex, Error> {
        let idx = self.allocate_new_page(pool, fixed_row_size)?;
        self.record_page_non_full(idx, fixed_row_size);
        Ok(idx)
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
        let res = f(&mut self[page_index]);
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
            .find(|(_, page_idx)| self[*page_idx].has_space_for_row(fixed_row_size, num_var_len_granules))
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
        blob_store: &mut dyn BlobStore,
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
                unsafe { page.insert_row(fixed_len, var_len, var_len_visitor, blob_store) }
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
        blob_store: &mut dyn BlobStore,
    ) -> BlobNumBytes {
        let page_index = row_ptr.page_index();

        self.with_updating_non_full_pages(page_index, fixed_row_size, |this| {
            let page = &mut this[page_index];

            // SAFETY:
            // - `row_ptr.page_offset()` does point to a valid row in this page
            //   as the caller promised that `row_ptr` points to a valid row in `self`.
            //
            // - `fixed_row_size` is consistent with the size in bytes of the fixed part of the row.
            //   The size is also conistent with `var_len_visitor`.
            unsafe { page.delete_row(row_ptr.page_offset(), fixed_row_size, var_len_visitor, blob_store) }
        })
    }

    /// Collect information about the page `self[page_index]` sufficient to update [`Self::non_full_pages`],
    /// then run `body` to update the page, and finally update [`Self::non_full_pages`] for its new fullness and capacity.
    ///
    /// `body` should not update any pages other than the one identified by `page_index`.
    fn with_updating_non_full_pages<Ret>(
        &mut self,
        page_index: PageIndex,
        fixed_row_size: Size,
        body: impl FnOnce(&mut Self) -> Ret,
    ) -> Ret {
        let page = &self[page_index];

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
    fn record_page_non_full(&mut self, page_index: PageIndex, fixed_row_size: Size) {
        debug_assert!(!self.non_full_pages.iter().any(|(_, idx)| *idx == page_index));

        let page = &self[page_index];
        let available_granules = page.available_var_len_granules();

        if !page.is_full(fixed_row_size) {
            self.non_full_pages.insert((available_granules, page_index));
        }
    }

    /// Materialize a view of rows in `self` for which the  `filter` returns `true`.
    ///
    /// # Safety
    ///
    /// - The `var_len_visitor` will visit the same set of `VarLenRef`s in the row
    ///   as the visitor provided to all other methods on `self`.
    ///
    /// - The `fixed_row_size` is consistent with the `var_len_visitor`
    ///   and is equal to the value provided to all other methods on `self`.
    pub unsafe fn copy_filter(
        &self,
        var_len_visitor: &impl VarLenMembers,
        fixed_row_size: Size,
        mut blob_policy: Option<&mut impl FnMut(BlobHash)>,
        mut filter: impl FnMut(&Page, PageOffset) -> bool,
    ) -> Self {
        // Build a new container to hold the materialized view.
        // Push pages into it later.
        let mut partial_copied_pages = Self::default();

        // A destination page that was not filled entirely,
        // or `None` if it's time to allocate a new destination page.
        let mut partial_page = None;

        // Copy each page.
        for from_page in self.iter() {
            // You may require multiple calls to `Page::copy_starting_from`
            // if `partial_page` fills up;
            // the first call starts from 0.
            let mut copy_starting_from = Some(PageOffset(0));

            // While there are unprocessed rows in `from_page`,
            while let Some(next_offset) = copy_starting_from.take() {
                // Grab the `partial_page` or allocate a new one.
                let mut to_page = partial_page.take().unwrap_or_else(|| Page::new(fixed_row_size));

                // Copy as many rows as will fit in `to_page`.
                //
                // SAFETY:
                //
                // - The `var_len_visitor` will visit the same set of `VarLenRef`s in the row
                //   as the visitor provided to all other methods on `self`.
                //   The `to_page` uses the same visitor as the `from_page`.
                //
                // - The `fixed_row_size` is consistent with the `var_len_visitor`
                //   and is equal to the value provided to all other methods on `self`,
                //   as promised by the caller.
                //   The newly made `to_page` uses the same `fixed_row_size` as the `from_page`.
                //
                // - The `next_offset` is either 0,
                //   which is always a valid starting offset for any row size,
                //   or it came from `copy_filter_into` in a previous iteration,
                //   which, given that `fixed_row_size` was valid,
                //   always returns a valid starting offset in case of `Continue(_)`.
                let cfi_ret = unsafe {
                    from_page.copy_filter_into(
                        next_offset,
                        &mut to_page,
                        fixed_row_size,
                        var_len_visitor,
                        blob_policy.as_mut(),
                        &mut filter,
                    )
                };
                copy_starting_from = if let ControlFlow::Continue(continue_point) = cfi_ret {
                    // If `to_page` couldn't fit all of `from_page`,
                    // repeat the `while_let` loop to copy the rest.
                    Some(continue_point)
                } else {
                    // If `to_page` fit all of `from_page`, we can move on.
                    None
                };

                // If `from_page` finished copying into `to_page`, then `to_page` may have extra room.
                //
                // If `copy_filtered_into` returns `Some`,
                // that means at least one row didn't have space in `to_page`,
                // so we must consider `to_page` full.
                //
                // Note that this is distinct from `Page::is_full`,
                // as that method considers the optimistic case of a row with no var-len members.
                if copy_starting_from.is_none() {
                    partial_page = Some(to_page);
                } else {
                    partial_copied_pages.pages.push(PageSlot::new_written(to_page));
                }
            }
        }

        partial_copied_pages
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
    pub fn set_contents(&mut self, pages: Vec<Box<Page>>, fixed_row_size: Size) {
        debug_assert!(self.is_empty());
        self.non_full_pages = pages
            .iter()
            .enumerate()
            .filter_map(|(idx, page)| {
                (!page.is_full(fixed_row_size)).then_some((page.available_var_len_granules(), PageIndex(idx as _)))
            })
            .collect();
        self.pages = pages
            .into_iter()
            .map(|page| PageSlot {
                page: SlotPage::Owned(page),
                written: false,
            })
            .collect();
    }

    /// Consumes the page manager, returning all the pages it held,
    /// except for those a [`CapturedPages`] still holds.
    pub fn into_page_iter(self) -> impl Iterator<Item = Box<Page>> {
        self.pages.into_iter().filter_map(PageSlot::into_page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{blob_store::NullBlobStore, page::tests::u64_row_size, var_len::AlignedVarLenOffsets};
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
                &mut NullBlobStore,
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
        unsafe { pages.delete_row(&VISITOR, u64_row_size(), ptr, &mut NullBlobStore) };
    }

    fn addresses<'a>(pages: impl Iterator<Item = &'a Page>) -> Vec<*const Page> {
        pages.map(|page| page as *const Page).collect()
    }

    fn bytes(page: &Page) -> Vec<u8> {
        bsatn::to_vec(page).unwrap()
    }

    #[test]
    fn a_write_copies_only_a_page_a_capture_still_holds() {
        let mut pages = full_pages(3);
        let before = addresses(pages.iter());
        let contents: Vec<_> = pages.iter().map(bytes).collect();

        let mut captured = pages.capture().into_iter();
        assert_eq!(addresses(pages.iter()), before);
        assert_eq!(addresses(captured.as_slice().iter().map(|page| &**page)), before);

        // The capture is done with the first page, so a write to it goes to the same memory.
        drop(captured.next());
        delete_row(&mut pages, 0, 0);
        assert_eq!(pages[PageIndex(0)].num_rows(), pages[PageIndex(2)].num_rows() - 1);
        assert_eq!(addresses(pages.iter()), before);

        // The second is still held, so the first write to it copies it, and the second write does not.
        delete_row(&mut pages, 1, 0);
        let after = addresses(pages.iter());
        assert_ne!(after[1], before[1]);
        assert_eq!(after[2], before[2]);
        delete_row(&mut pages, 1, 1);
        assert_eq!(addresses(pages.iter()), after);

        // The capture did not see any of the writes.
        assert_eq!(
            Vec::from_iter(captured.as_slice().iter().map(|page| bytes(page))),
            contents[1..]
        );

        drop(captured);
        pages.release_captured();
        assert_eq!(addresses(pages.iter()), after);
        assert!(pages.pages.iter().all(|slot| matches!(slot.page, SlotPage::Owned(_))));
        assert_eq!(pages.into_page_iter().count(), 3);
    }

    #[test]
    fn a_hash_computed_by_a_capture_is_kept_until_the_page_is_written_to() {
        let mut pages = full_pages(2);
        assert!(pages.iter().all(|page| page.unmodified_hash().is_none()));

        let hashes: Vec<_> = pages
            .capture()
            .into_iter()
            .map(|page| page.save_or_get_content_hash())
            .collect();
        assert_eq!(
            Vec::from_iter(pages.iter().map(|page| *page.unmodified_hash().unwrap())),
            hashes
        );

        delete_row(&mut pages, 0, 0);
        assert_eq!(pages[PageIndex(0)].unmodified_hash(), None);
        assert_eq!(pages[PageIndex(1)].unmodified_hash(), Some(&hashes[1]));
    }

    #[test]
    fn a_capture_tells_which_pages_were_written_since_the_last_one() {
        let mut pages = full_pages(3);
        let written = |pages: &mut Pages| -> Vec<_> {
            let captured = pages.capture().into_iter();
            captured.map(|page| page.is_recently_written()).collect()
        };
        assert_eq!(written(&mut pages), [true, true, true]);
        delete_row(&mut pages, 1, 0);
        assert_eq!(written(&mut pages), [false, true, false]);
        assert_eq!(written(&mut pages), [false, false, false]);

        let restored = pages.into_page_iter().collect();
        let mut pages = Pages::default();
        pages.set_contents(restored, u64_row_size());
        assert_eq!(written(&mut pages), [false, false, false]);
    }

    #[test]
    fn captures_overlap_and_outlive_the_pages() {
        let mut pages = full_pages(1);
        let first_contents = bytes(&pages[PageIndex(0)]);
        let first = pages.capture();
        delete_row(&mut pages, 0, 0);
        let second_contents = bytes(&pages[PageIndex(0)]);
        let second = pages.capture();
        delete_row(&mut pages, 0, 1);
        assert_eq!(pages.into_page_iter().count(), 1);

        assert_eq!(
            Vec::from_iter(first.into_iter().map(|page| bytes(&page))),
            [first_contents]
        );
        assert_eq!(
            Vec::from_iter(second.into_iter().map(|page| bytes(&page))),
            [second_contents]
        );
    }
}
