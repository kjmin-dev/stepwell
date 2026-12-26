//! Lists that end at a number of bytes.

/// Builds a query for rows with large values that reads only the values that fit into a limit.
/// SQLite knows the length of a value without reading it.
///
/// - `$keys` selects `no`, which identifies a row, and `place`, the order of the rows.
/// - `$size` is the number of bytes of a row in `$table b`, whose key is the column `$key`.
/// - `$rows` selects from `chosen c`: the first rows, up to and including the one that exceeds
///   `$limit`.
macro_rules! until {
    ($keys:expr, ($table:literal, $key:literal, $size:expr), $limit:expr, $rows:expr) => {
        stepwell_core::join!(
            "WITH chosen AS (SELECT no, place, sum(size) OVER (ORDER BY place \
             ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS used FROM (SELECT k.no, k.place, \
             (SELECT ",
            $size,
            " FROM ",
            $table,
            " b WHERE b.",
            $key,
            " = k.no) AS size FROM (",
            $keys,
            ") k)) ",
            $rows,
            " WHERE coalesce(c.used, 0) <= ",
            $limit,
            " ORDER BY c.place"
        )
    };
}

/// The query for the events that `$keys` selects by their `seq`, up to the first one that does not
/// fit into a batch.
macro_rules! events_until {
    ($keys:expr) => {
        $crate::until::until!(
            $keys,
            ("event", "seq", stepwell_core::columns::EVENT_SIZE),
            stepwell_core::decimal!(stepwell_core::constants::PAGE_BYTES),
            "SELECT {columns} FROM chosen c CROSS JOIN event ON seq = c.no"
        )
    };
}

pub(crate) use {events_until, until};
