//! A graph: tasks, the dependencies between them, and the events that tell what happened.

mod amend;
mod attempt;
mod machine;
mod types;
mod work;

#[cfg(test)]
mod tests;

pub use machine::Graph;
pub use types::{
    Amendment, Caller, Change, Code, Command, Completed, DepRow, Dependency, Detail, Dispatch,
    Event, Known, Lease, Load, Note, Reason, Reject, Reply, Report, Rows, Save, Started,
    Submission, TaskSpec, admit_inputs,
};
