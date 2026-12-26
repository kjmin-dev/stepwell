//! The rows of the core as columns.

use super::tables::{
    attempt, demand, dispatch, edge, event, graph, graph_slot, pool, pool_graph, pool_link,
    pool_slot, task, task_body,
};
use super::{Columns, Decode, Encode, List, Read, Row, Set, Value, next, put};
use crate::event::EVENT_OVERHEAD;
use crate::graph::{DepRow, Dispatch};
use crate::message::GraphRef;
use crate::model::{
    AttemptRow, BodyRow, Checkpoint, DemandRow, EdgeRow, EventRow, GraphRow, GraphSlotRow, LinkRow,
    PoolGraphRow, PoolRow, PoolSlotRow, TaskRow,
};
use crate::view::{ITEM_OVERHEAD, Input, TaskItem};
use crate::{decimal, join};

/// Reads a struct: the columns of each field, in the order of the statement.
macro_rules! decode {
    ($record:ident {
        $first:ident = $first_columns:ty $(, $field:ident = $columns:ty)* $(,)?
    }) => {
        impl Columns for $record {
            const LIST: List = List::All(&[
                <$first_columns as Columns>::LIST,
                $(<$columns as Columns>::LIST),*
            ]);
        }

        impl Decode for $record {
            type Row = Self;

            fn decode(row: &dyn Row, mut at: usize) -> Read<Self> {
                Ok(Self {
                    $first: next::<$first_columns>(row, &mut at)?,
                    $($field: next::<$columns>(row, &mut at)?,)*
                })
            }

            fn is_missing(row: &dyn Row, at: usize) -> bool {
                <$first_columns as Decode>::is_missing(row, at)
            }
        }
    };
}

/// Stores fields of a struct. `$from` is the struct, and `$columns` are the columns of each field.
macro_rules! encode {
    ($type:ident from $record:ident { $($field:ident = $columns:ty),* $(,)? }) => {
        impl Encode for $type {
            type Ref<'a> = &'a $record;

            fn encode<'a>(from: &'a $record, out: &mut [Value<'a>]) {
                let mut at = 0;
                $(put::<$columns>(&from.$field, out, &mut at);)*
            }
        }
    };
}

/// Reads and stores a struct.
macro_rules! record {
    ($record:ident in $table:ident { $($field:ident),* $(,)? }) => {
        record! { $record { $($field = $table::$field),* } }
    };
    ($record:ident { $($field:ident = $columns:ty),* $(,)? }) => {
        decode! { $record { $($field = $columns),* } }
        encode! { $record from $record { $($field = $columns),* } }
    };
}

/// Stores only the columns that an update changes, and the key.
macro_rules! part {
    ($(#[$doc:meta])* $part:ident of $record:ident in $table:ident { $($field:ident),* $(,)? }) => {
        $(#[$doc])*
        pub enum $part {}

        impl Columns for $part {
            const LIST: List = List::All(&[$($table::$field::LIST),*]);
        }

        encode! { $part from $record { $($field = $table::$field),* } }
    };
}

record! { GraphRow in graph {
    namespace, graph_id, incarnation, owner, sink, state, revision, open_tasks, next_task,
    next_attempt, next_seq, acked_seq, feed_tries, feed_wake_at, created_at, settled_at, retain_ms,
} }

part! {
    /// What changes in the row of a graph.
    GraphProgress of GraphRow in graph {
        incarnation, state, revision, open_tasks, next_task, next_attempt, next_seq, acked_seq,
        feed_tries, feed_wake_at, settled_at,
    }
}

record! { TaskRow in task {
    task_no, task_key, kind, pool_id, class, max_tries, max_attempts, delay_ms, spec_hash,
    generation, state, deps_left, tries, attempts, last_attempt, ready_at, wake_at, inputs_hash,
    result_hash, result_digest,
} }

part! {
    /// What an amendment changes in the row of a task.
    TaskDefinition of TaskRow in task {
        task_no, kind, pool_id, class, max_tries, max_attempts, delay_ms, spec_hash,
    }
}

part! {
    /// What a transition changes in the row of a task, without the timer.
    TaskProgress of TaskRow in task {
        task_no, generation, state, deps_left, tries, attempts, last_attempt, ready_at, inputs_hash,
        result_hash, result_digest,
    }
}

decode! { BodyRow {
    payload = task_body::payload,
    result = task_body::result,
    error = task_body::error,
    checkpoint = Option<Checkpoint>,
} }

record! { Checkpoint {
    value = Set<task_body::checkpoint>,
    generation = Set<task_body::checkpoint_generation>,
    number = Set<task_body::checkpoint_no>,
} }

/// The result or the error of a finished task, which does not need its checkpoint any more.
pub type Finished<Outcome> = (task_body::task_no, Set<Outcome>, Option<Checkpoint>);

record! { EdgeRow { child = edge::child, parent = edge::parent, on = edge::satisfied_by } }

// The table `task` is the parent.
decode! { DepRow {
    child = edge::child,
    key = task::task_key,
    on = edge::satisfied_by,
    state = task::state,
    digest = task::result_digest,
} }

record! { AttemptRow in attempt {
    task_no, attempt, generation, state, token_key, pool_id, slot_no, executor, granted_at,
    started_at, lease_until, deadline, ended_at, error_class, woken,
} }

part! {
    /// What changes in the row of an attempt.
    AttemptProgress of AttemptRow in attempt {
        task_no, attempt, state, executor, granted_at, started_at, lease_until, deadline, ended_at,
        error_class, woken,
    }
}

record! { GraphSlotRow in graph_slot {
    pool_id, slot_no, task_no, attempt, route, max_attempt_ms, wake_at, outcome, released_seq,
} }

part! {
    /// What changes in the row of a slot of a graph.
    SlotUse of GraphSlotRow in graph_slot {
        pool_id, slot_no, attempt, wake_at, outcome, released_seq,
    }
}

record! { LinkRow in pool_link { pool_id, seq, acked_seq, last_slot, wake_at } }

record! { EventRow in event { seq, recorded_at, kind, task_key, generation, body } }

record! { PoolRow in pool {
    namespace, pool_id, route, capacity, working, max_attempt_ms, max_per_owner, state, state_until,
    failures, throttled_at, recover_at, epoch_slot, next_slot, next_turn, rate_slots, rate_ms,
    rate_until,
} }

part! {
    /// What changes in the row of a pool.
    PoolProgress of PoolRow in pool {
        route, capacity, working, max_attempt_ms, max_per_owner, state, state_until, failures,
        throttled_at, recover_at, epoch_slot, next_slot, next_turn, rate_slots, rate_ms, rate_until,
    }
}

record! { DemandRow in demand { owner, waiting } }

record! { PoolGraphRow in pool_graph { incarnation, seq } }

record! { PoolSlotRow in pool_slot {
    graph_id, class, owner, offered, granted_at, expires_at, wake_at,
} }

record! { GraphRef {
    namespace = dispatch::namespace,
    id = dispatch::graph_id,
    incarnation = dispatch::incarnation,
} }

record! { Dispatch {
    graph = GraphRef,
    route = dispatch::route,
    class = dispatch::class,
    task = dispatch::task_key,
    kind = dispatch::kind,
    attempt = dispatch::attempt,
    token_key = dispatch::token_key,
} }

decode! { TaskItem { task = TaskRow, result = task_body::result, error = task_body::error } }

decode! { Input { dep = DepRow, result = task_body::result, error = task_body::error } }

/// What a list counts for the result and error of a task in the table `task_body b`. It is the same
/// as [`TaskItem::size`] with its overhead.
pub const ITEM_SIZE: &str = join!(
    "coalesce(octet_length(b.result), 0) + coalesce(octet_length(b.error), 0) + ",
    decimal!(ITEM_OVERHEAD)
);

/// What a batch counts for an event in the table `event b`, the same as [`EventRow::json_len`].
pub const EVENT_SIZE: &str = join!(
    "octet_length(b.body) + coalesce(octet_length(b.task_key), 0) + ",
    decimal!(EVENT_OVERHEAD)
);
