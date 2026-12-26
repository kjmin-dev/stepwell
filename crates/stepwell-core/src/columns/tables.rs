//! The tables. Each module is a table, and each type in it is one of its columns, in the order of
//! the schema.
//!
//! These entries repeat what the schemas in `stepwell-sqlite` and `stepwell-shared` say. A test
//! compares them with every database. Columns that only one storage uses are missing here, such as
//! `graph_no`.

use std::sync::Arc;

use super::{Cell, Column, Field, Invalid};
use crate::hash::Hash;
use crate::model::{AttemptState, Condition, GraphState, Outcome, PoolState, TaskState};
use crate::{Bytes, Millis, Name};

/// A table with all of its columns.
#[derive(Clone, Copy, Debug)]
pub struct Table {
    /// The name.
    pub name: &'static str,
    /// The columns, beginning with the key.
    pub columns: &'static [Column],
}

/// Defines tables: the name, how statements call the table, the columns of the key in brackets, and
/// the others. A column can have another name than its type if that is a word of Rust.
macro_rules! tables {
    ($list:ident; $(
        $(#[$doc:meta])*
        $table:ident $(as $alias:ident)? [$($key:ident: $key_type:ty),*] {
            $($column:ident $(($name:literal))?: $type:ty),* $(,)?
        }
    )*) => {
        $(
            $(#[$doc])*
            #[allow(non_camel_case_types, reason = "they are named like the columns")]
            pub mod $table {
                use super::*;

                /// The table.
                pub const TABLE: Table = Table {
                    name: stringify!($table),
                    columns: &[$($key::COLUMN,)* $($column::COLUMN),*],
                };

                /// How statements call it.
                const ALIAS: &str = concat!($(stringify!($alias))?);

                $(column!($table $key (stringify!($key)) $key_type, true);)*
                $(column!($table $column (name!($column $($name)?)) $type, false);)*
            }
        )*

        /// All tables.
        pub const $list: &[Table] = &[$($table::TABLE),*];
    };
}

macro_rules! name {
    ($column:ident) => {
        stringify!($column)
    };
    ($column:ident $name:literal) => {
        $name
    };
}

macro_rules! column {
    ($table:ident $column:ident ($name:expr) $type:ty, $key:literal) => {
        #[doc = concat!("The column `", $name, "`.")]
        pub enum $column {}

        impl Field for $column {
            type Value = $type;
            const COLUMN: Column = Column {
                table: stringify!($table),
                alias: ALIAS,
                name: $name,
                kind: <$type as Cell>::TYPE,
                nullable: <$type as Cell>::NULLABLE,
                key: $key,
            };
            const PATH: Invalid = concat!(stringify!($table), ".", $name);
        }
    };
}

tables! { ALL;
    /// The graph.
    graph [] {
        namespace: Name,
        graph_id: Name,
        incarnation: Millis,
        owner: Name,
        sink: Option<Name>,
        state: GraphState,
        revision: u32,
        open_tasks: u32,
        next_task: u32,
        next_attempt: u32,
        next_seq: i64,
        acked_seq: i64,
        feed_tries: u32,
        feed_wake_at: Option<Millis>,
        created_at: Millis,
        settled_at: Option<Millis>,
        retain_ms: Millis,
    }

    /// One row for each submission or amendment.
    revision [revision: u32] {
        request_hash: Hash,
        applied_at: Millis,
    }

    /// The scheduling columns of tasks.
    task as t [task_no: u32] {
        task_key: Name,
        kind: Name,
        pool_id: Name,
        class: u8,
        max_tries: u32,
        max_attempts: u32,
        spec_hash: Hash,
        generation: u32,
        state: TaskState,
        deps_left: u32,
        tries: u32,
        attempts: u32,
        last_attempt: Option<u32>,
        ready_at: Option<Millis>,
        wake_at: Option<Millis>,
        inputs_hash: Option<Hash>,
        result_hash: Option<Hash>,
        result_digest: Option<Hash>,
        delay_ms: Option<Millis>,
    }

    /// Payloads, results, errors, and checkpoints of tasks.
    task_body as b [task_no: u32] {
        payload: Bytes,
        result: Option<Bytes>,
        error: Option<Arc<str>>,
        checkpoint: Option<Bytes>,
        checkpoint_generation: Option<u32>,
        checkpoint_no: Option<u32>,
    }

    /// Dependencies between tasks.
    edge as e [child: u32, parent: u32] {
        satisfied_by: Condition,
    }

    /// Attempts.
    attempt as a [task_no: u32, attempt: u32] {
        generation: u32,
        state: AttemptState,
        token_key: u32,
        pool_id: Name,
        slot_no: i64,
        executor: Option<Name>,
        granted_at: Millis,
        started_at: Option<Millis>,
        lease_until: Millis,
        deadline: Option<Millis>,
        ended_at: Option<Millis>,
        error_class: Option<Outcome>,
        woken: bool,
    }

    /// Slots as the graph sees them.
    graph_slot as s [pool_id: Name, slot_no: i64] {
        task_no: Option<u32>,
        attempt: Option<u32>,
        route: Name,
        max_attempt_ms: Millis,
        wake_at: Option<Millis>,
        outcome: Option<Outcome>,
        released_seq: Option<i64>,
    }

    /// What a graph knows about its pools.
    pool_link [pool_id: Name] {
        seq: i64,
        acked_seq: i64,
        last_slot: i64,
        wake_at: Option<Millis>,
    }

    /// Events that were not acknowledged.
    event [seq: i64] {
        recorded_at: Millis,
        kind ("type"): Arc<str>,
        task_key: Option<Name>,
        generation: Option<u32>,
        body: Bytes,
    }

    /// The pool.
    pool [] {
        namespace: Name,
        pool_id: Name,
        route: Name,
        capacity: u32,
        working: u32,
        max_attempt_ms: Millis,
        max_per_owner: Option<u32>,
        state: PoolState,
        state_until: Option<Millis>,
        failures: u32,
        throttled_at: Option<Millis>,
        recover_at: Option<Millis>,
        epoch_slot: i64,
        next_slot: i64,
        next_turn: i64,
        rate_slots: Option<u32>,
        rate_ms: Option<Millis>,
        rate_until: Option<Millis>,
    }

    /// How many slots were granted in each recent part of the period of the rate.
    pool_rate [began_at: Millis] {
        slots: u32,
    }

    /// Reserved slots of each class.
    pool_class [class: u8] {
        reserved: u32,
    }

    /// Waiting tasks of each graph and class.
    demand [graph_id: Name, class: u8] {
        owner: Name,
        waiting: u32,
    }

    /// The last report of each graph that the pool has applied.
    pool_graph [graph_id: Name] {
        incarnation: Millis,
        seq: i64,
    }

    /// The turn of each waiting owner.
    owner_turn [owner: Name] {
        turn: i64,
    }

    /// Slots as the pool sees them.
    pool_slot [slot_no: i64] {
        graph_id: Name,
        class: u8,
        owner: Name,
        offered: bool,
        granted_at: Millis,
        expires_at: Millis,
        wake_at: Option<Millis>,
    }

    /// The graphs in the catalog, which only SQLite has.
    graph_entry [namespace: Name, graph_id: Name] {
        incarnation: Millis,
        owner: Name,
        announced_at: Millis,
        check_at: Millis,
    }

    /// The pools in the catalog, which only SQLite has.
    pool_entry [namespace: Name, pool_id: Name] {
        check_at: Millis,
    }

    /// Offers of attempts, which only shared databases have.
    dispatch [attempt: u32] {
        namespace: Name,
        route: Name,
        class: u8,
        graph_id: Name,
        incarnation: Millis,
        task_key: Name,
        kind: Name,
        token_key: u32,
        sends: u32,
        available_at: Millis,
    }
}
