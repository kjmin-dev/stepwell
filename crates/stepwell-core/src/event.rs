//! The events of a graph as they are stored and sent.

use std::sync::Arc;

use crate::constants::MAX_MESSAGE;
use crate::hash::Hash;
use crate::json;
use crate::model::{EventRow, Millis, Outcome, TaskState};

/// Bytes that the JSON object of an event needs in addition to its body and task key, at most.
pub const EVENT_OVERHEAD: usize = 120;

/// Attempts and times of a generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timing {
    /// Attempts that were started.
    pub attempts: u32,
    /// Attempts that count toward `max_tries`.
    pub tries: u32,
    /// From when the task first became ready until the last start.
    pub wait_ms: Millis,
    /// From that start until the outcome was known.
    pub run_ms: Millis,
}

fn timing(out: &mut Vec<u8>, timing: Option<Timing>) {
    json::key(out, "timing");
    let Some(timing) = timing else {
        out.extend_from_slice(b"null");
        return;
    };
    out.push(b'{');
    for (key, value) in [
        ("attempts", i64::from(timing.attempts)),
        ("tries", i64::from(timing.tries)),
        ("wait_ms", timing.wait_ms),
        ("run_ms", timing.run_ms),
    ] {
        json::key(out, key);
        json::number(out, value);
    }
    out.push(b'}');
}

/// Body of `task.succeeded`.
pub(crate) fn succeeded(
    result: &[u8],
    digest: &Hash,
    inputs: &Hash,
    reused: bool,
    time: Option<Timing>,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(result.len() + 300);
    out.extend_from_slice(b"{\"result\":");
    out.extend_from_slice(result);
    json::key(&mut out, "digest");
    json::string(&mut out, &digest.to_text());
    json::key(&mut out, "inputs_hash");
    json::string(&mut out, &inputs.to_text());
    json::key(&mut out, "reused");
    out.extend_from_slice(if reused { b"true" } else { b"false" });
    timing(&mut out, time);
    out.push(b'}');
    out
}

/// The JSON object `error` of a failed task.
pub(crate) fn error(class: Outcome, message: &str) -> Arc<str> {
    let mut end = message.len().min(MAX_MESSAGE);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = b"{\"class\":".to_vec();
    json::string(&mut out, class.as_str());
    json::key(&mut out, "message");
    json::string(&mut out, &message[..end]);
    out.push(b'}');
    String::from_utf8(out)
        .expect("JSON from text is text")
        .into()
}

/// Body of `task.failed`.
pub(crate) fn failed(error: &str, time: Option<Timing>) -> Vec<u8> {
    let mut out = b"{\"error\":".to_vec();
    out.extend_from_slice(error.as_bytes());
    timing(&mut out, time);
    out.push(b'}');
    out
}

/// Body of `task.skipped`.
pub(crate) fn skipped(dependency: &str) -> Vec<u8> {
    let mut out = b"{\"dependency\":".to_vec();
    json::string(&mut out, dependency);
    out.push(b'}');
    out
}

/// Body of `graph.settled` and, without counts, of `graph.canceled`.
pub(crate) fn graph(revision: u32, counts: Option<&[u32; 9]>) -> Vec<u8> {
    let mut out = b"{\"revision\":".to_vec();
    json::number(&mut out, i64::from(revision));
    if let Some(counts) = counts {
        json::key(&mut out, "tasks");
        write_counts(&mut out, counts);
    }
    out.push(b'}');
    out
}

/// Appends an object with the number of tasks in each state.
pub(crate) fn write_counts(out: &mut Vec<u8>, counts: &[u32; 9]) {
    out.push(b'{');
    for (state, count) in TaskState::ALL.iter().zip(counts) {
        json::key(out, state.as_str());
        json::number(out, i64::from(*count));
    }
    out.push(b'}');
}

impl EventRow {
    /// Appends the complete JSON object of the protocol.
    pub fn write_json(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(b"{\"seq\":");
        json::number(out, self.seq);
        json::key(out, "at");
        json::number(out, self.recorded_at);
        json::key(out, "type");
        json::string(out, &self.kind);
        if let Some(task) = &self.task_key {
            json::key(out, "task");
            json::string(out, task);
        }
        if let Some(generation) = self.generation {
            json::key(out, "generation");
            json::number(out, i64::from(generation));
        }
        if self.body.len() > 2 {
            out.push(b',');
        }
        out.extend_from_slice(&self.body[1..]);
    }

    /// An upper bound for the length of the JSON object.
    pub fn json_len(&self) -> usize {
        self.body.len() + self.task_key.as_ref().map_or(0, |key| key.len()) + EVENT_OVERHEAD
    }
}

/// How many of these events fit into one batch of 1 MiB. At least one always does.
pub fn batch_len(events: &[EventRow], limit: usize) -> usize {
    let mut bytes = 0;
    let fitting = events
        .iter()
        .take_while(|event| {
            bytes += event.json_len();
            bytes <= limit
        })
        .count();
    fitting.max(1).min(events.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Name;

    #[test]
    fn events_have_the_form_of_the_protocol() {
        let digest = Hash::of_bytes(b"1");
        let time = Timing {
            attempts: 2,
            tries: 1,
            wait_ms: 4200,
            run_ms: 1850,
        };
        let row = EventRow {
            seq: 12,
            recorded_at: 5,
            kind: "task.succeeded".into(),
            task_key: Some(Name::new("page-1/render").unwrap()),
            generation: Some(8),
            body: succeeded(b"{\"ref\":1}", &digest, &digest, false, Some(time)).into(),
        };
        let mut out = Vec::new();
        row.write_json(&mut out);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            format!(
                "{{\"seq\":12,\"at\":5,\"type\":\"task.succeeded\",\"task\":\"page-1/render\",\"generation\":8,\
                 \"result\":{{\"ref\":1}},\"digest\":\"{0}\",\"inputs_hash\":\"{0}\",\"reused\":false,\
                 \"timing\":{{\"attempts\":2,\"tries\":1,\"wait_ms\":4200,\"run_ms\":1850}}}}",
                digest.to_text()
            )
        );
    }

    #[test]
    fn long_messages_are_cut_between_characters() {
        let text = error(Outcome::Permanent, &"é".repeat(MAX_MESSAGE));
        assert_eq!(text.matches('é').count(), MAX_MESSAGE / 2);
        let odd = error(Outcome::Permanent, &format!("a{}", "é".repeat(MAX_MESSAGE)));
        assert_eq!(odd.matches('é').count(), MAX_MESSAGE / 2 - 1);
    }

    #[test]
    fn a_batch_has_at_least_one_event() {
        let row = EventRow {
            seq: 1,
            recorded_at: 0,
            kind: "task.succeeded".into(),
            task_key: None,
            generation: None,
            body: vec![b' '; 1000].into(),
        };
        let rows = vec![row; 10];
        assert_eq!(batch_len(&rows, 10), 1);
        assert_eq!(batch_len(&rows, 1120 * 3), 3);
        assert_eq!(batch_len(&rows, 1 << 20), 10);
        assert_eq!(batch_len(&[], 1 << 20), 0);
    }
}
