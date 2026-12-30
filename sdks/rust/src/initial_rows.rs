//! The first answer to a subscription, taken a few rows at a time.
//!
//! A subscription is answered with every row its queries match, in one
//! message. A table that keeps its rows in a store of the caller's
//! ([`crate::client_cache::RowStore`]) is one with many rows, of which memory
//! holds none, so its share of the answer is unpacked, applied and handed to
//! the row callbacks in parts, each once the part before it is processed. What
//! the answer holds in memory is its message and the rows of one part.

use std::sync::{Mutex, PoisonError};

use spacetimedb_client_api_messages::websocket::{
    common::{BsatnRowList, RowListLen as _, RowSizeHint},
    v2::{QueryRows, SingleTableRows},
};

/// The most rows of one part.
const PART_ROWS: usize = 256;

/// The tables of the process whose rows go to a store.
static IN_A_STORE: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

/// Note that the rows of `table` go to a store.
pub(crate) fn note_in_a_store(table: &'static str) {
    let mut tables = IN_A_STORE.lock().unwrap_or_else(PoisonError::into_inner);
    if !tables.contains(&table) {
        tables.push(table);
    }
}

fn is_in_a_store(table: &str) -> bool {
    let tables = IN_A_STORE.lock().unwrap_or_else(PoisonError::into_inner);
    tables.iter().any(|name| *name == table)
}

/// The rows of `answer` that are taken in parts, table by table, and the rest,
/// which is applied as one update.
pub(crate) fn split(answer: QueryRows) -> (Vec<SingleTableRows>, QueryRows) {
    let (in_parts, whole): (Vec<_>, Vec<_>) = answer
        .tables
        .into_vec()
        .into_iter()
        .partition(|table| table.rows.len() > PART_ROWS && is_in_a_store(&table.table));
    (in_parts, QueryRows { tables: whole.into() })
}

/// `table` in parts of [`PART_ROWS`] rows, in the order of the answer, each a
/// view of the message's own bytes.
pub(crate) fn parts(table: SingleTableRows) -> impl Iterator<Item = QueryRows> {
    let (rows, name) = (table.rows.len(), table.table);
    let (hint, data) = table.rows.into_inner();
    (0..rows).step_by(PART_ROWS).map(move |first| {
        let end = rows.min(first + PART_ROWS);
        let (hint, data) = match &hint {
            RowSizeHint::FixedSize(size) => {
                let row = usize::from(*size);
                (RowSizeHint::FixedSize(*size), data.slice(first * row..end * row))
            }
            RowSizeHint::RowOffsets(offsets) => {
                let from = offsets[first];
                let to = offsets.get(end).copied().unwrap_or(data.len() as u64);
                let rebased: Vec<u64> = offsets[first..end].iter().map(|offset| offset - from).collect();
                (
                    RowSizeHint::RowOffsets(rebased.into()),
                    data.slice(from as usize..to as usize),
                )
            }
        };
        QueryRows {
            tables: [SingleTableRows {
                table: name.clone(),
                rows: BsatnRowList::new(hint, data),
            }]
            .into(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn answer(table: &'static str, rows: BsatnRowList) -> SingleTableRows {
        SingleTableRows {
            table: table.into(),
            rows,
        }
    }

    /// Rows whose lengths differ, an empty one among them.
    fn of_differing_lengths(count: usize) -> BsatnRowList {
        let (mut data, mut offsets) = (Vec::new(), Vec::new());
        for row in 0..count {
            offsets.push(data.len() as u64);
            data.extend(std::iter::repeat_n(row as u8, row % 5));
        }
        BsatnRowList::new(RowSizeHint::RowOffsets(offsets.into()), data.into())
    }

    fn of_one_length(count: usize) -> BsatnRowList {
        let data: Vec<u8> = (0..count).flat_map(|row| (row as u32).to_le_bytes()).collect();
        BsatnRowList::new(RowSizeHint::FixedSize(4), data.into())
    }

    fn rows_of(list: &BsatnRowList) -> Vec<Bytes> {
        list.into_iter().collect()
    }

    #[test]
    fn the_parts_of_an_answer_are_its_rows_in_order() {
        for count in [1, PART_ROWS - 1, PART_ROWS, PART_ROWS + 1, 3 * PART_ROWS + 7] {
            for list in [of_differing_lengths(count), of_one_length(count)] {
                let whole = rows_of(&list);
                let parts: Vec<_> = parts(answer("files", list)).collect();
                assert_eq!(parts.len(), count.div_ceil(PART_ROWS));
                let mut taken = Vec::new();
                for part in &parts {
                    let [table] = &*part.tables else {
                        panic!("a part is of one table")
                    };
                    assert_eq!(&table.table[..], "files");
                    assert!((1..=PART_ROWS).contains(&table.rows.len()));
                    taken.extend(rows_of(&table.rows));
                }
                assert_eq!(taken, whole, "{count} rows");
            }
        }
    }

    #[test]
    fn a_table_in_a_store_with_many_rows_is_taken_in_parts() {
        note_in_a_store("many files");
        note_in_a_store("few files");
        let (in_parts, whole) = split(QueryRows {
            tables: [
                answer("many files", of_one_length(PART_ROWS + 1)),
                answer("few files", of_one_length(PART_ROWS)),
                answer("files in memory", of_one_length(4 * PART_ROWS)),
            ]
            .into(),
        });
        let names = |tables: &[SingleTableRows]| -> Vec<String> {
            tables.iter().map(|table| table.table.to_string()).collect()
        };
        assert_eq!(names(&in_parts), ["many files"]);
        assert_eq!(names(&whole.tables), ["few files", "files in memory"]);
    }
}
