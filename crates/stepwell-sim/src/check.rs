//! The rules that have to hold after every step, and at the end of a run.

use std::collections::{BTreeMap, BTreeSet};

use stepwell_core::constants::OFFER_AGE;
use stepwell_core::graph::TaskSpec;
use stepwell_core::hash::{Hash, inputs_hash};
use stepwell_core::memory::{GraphData, Memory, PoolData};
use stepwell_core::model::{
    AttemptState, Condition, GraphRow, GraphState, Outcome, PoolRow, PoolSlotRow, PoolState,
    TaskRow, TaskState,
};
use stepwell_core::pool;
use stepwell_core::{Name, UnitId};

use crate::app::Feed;
use crate::executor::{digest, output};
use crate::world::World;

/// Checks the rows of a graph.
#[allow(clippy::too_many_lines, reason = "one check after the other")]
pub(crate) fn graph(memory: &Memory, unit: &UnitId) -> Result<(), String> {
    let Some(data) = memory.graphs.get(unit) else {
        return Ok(());
    };
    let graph = data.graph.as_ref().ok_or("rows without a graph")?;
    let mut open = 0;
    let mut users = BTreeSet::new();
    for task in data.tasks.values() {
        let key = &task.task_key;
        let state = task.state;
        open += u32::from(!state.is_finished());
        let unfinished = data
            .deps(task.task_no)
            .iter()
            .filter(|dep| !dep.state.is_finished())
            .count();
        if state == TaskState::Blocked && task.deps_left as usize != unfinished {
            return Err(format!(
                "{key} waits for {}, but {unfinished} are open",
                task.deps_left
            ));
        }
        if state != TaskState::Blocked
            && unfinished > 0
            && graph.state != GraphState::Canceled
            && graph.state != GraphState::Deleting
        {
            return Err(format!(
                "{key} is {state} before its dependencies have finished"
            ));
        }
        let is_resolved = state != TaskState::Blocked && state != TaskState::Canceled;
        if is_resolved && state != TaskState::Skipped {
            let deps = data.deps(task.task_no);
            let deps = deps
                .iter()
                .map(|dep| (dep.key.as_str(), dep.state, dep.digest));
            if task.inputs_hash != Some(inputs_hash(&task.spec_hash, deps)) {
                return Err(format!("{key} is {state} with the hash of other inputs"));
            }
        }
        // A recovery runs tasks again whose attempts are unknown.
        let is_recovered = graph.incarnation != graph.created_at;
        let (mut started, mut tries) = (0, 0);
        let mut goes_on = false;
        for row in data
            .attempts
            .range((task.task_no, 0)..=(task.task_no, u32::MAX))
            .map(|(_, row)| row)
            .filter(|row| row.generation == task.generation)
        {
            // An attempt after one that waited is not another one.
            started += u32::from(row.started_at.is_some() && !goes_on);
            tries += u32::from(row.error_class.is_some_and(Outcome::is_try));
            let is_unused = row.state == AttemptState::Lost && row.started_at.is_none();
            if is_unused && !goes_on && !is_recovered {
                return Err(format!("{key} keeps an attempt that nobody has started"));
            }
            goes_on = row.state == AttemptState::Waited;
        }
        if (task.attempts, task.tries) != (started, tries) {
            return Err(format!(
                "{key} counts {} attempts and {} tries, but has {started} and {tries}",
                task.attempts, task.tries
            ));
        }
        let is_exceeded = task.attempts > task.max_attempts || task.tries > task.max_tries;
        if is_exceeded && !is_recovered && graph.revision == task.generation {
            return Err(format!("{key} was started more often than allowed"));
        }
        let needs_timer = match state {
            TaskState::Blocked => task.deps_left == 0,
            TaskState::Granted | TaskState::Running | TaskState::RetryWait => true,
            _ => false,
        };
        if needs_timer != task.wake_at.is_some() {
            return Err(format!(
                "{key} is {state} with the timer {:?}",
                task.wake_at
            ));
        }
        let expected = match state {
            TaskState::Granted => AttemptState::Granted,
            TaskState::Running => AttemptState::Running,
            _ => continue,
        };
        let attempt = task
            .last_attempt
            .and_then(|no| data.attempts.get(&(task.task_no, no)))
            .ok_or_else(|| format!("{key} is {state} without an attempt"))?;
        let slot = data.slots.get(&(attempt.pool_id.clone(), attempt.slot_no));
        if attempt.state != expected || attempt.generation != task.generation {
            return Err(format!(
                "{key} is {state}, but its attempt is {}",
                attempt.state
            ));
        }
        if slot.is_none_or(|slot| slot.released_seq.is_some()) {
            return Err(format!("{key} is {state} without a slot"));
        }
        if slot.is_some_and(|slot| slot.attempt != Some(attempt.attempt)) {
            return Err(format!("the slot of {key} belongs to another attempt"));
        }
        if attempt
            .deadline
            .is_some_and(|end| attempt.lease_until > end)
        {
            return Err(format!("the lease of {key} is longer than its attempt"));
        }
        if task.wake_at.is_some_and(|at| at > attempt.lease_until) {
            return Err(format!(
                "the timer of {key} comes after the end of its lease"
            ));
        }
        users.insert((attempt.pool_id.clone(), attempt.slot_no));
    }
    if open != graph.open_tasks {
        return Err(format!(
            "open_tasks is {}, but {open} tasks are open",
            graph.open_tasks
        ));
    }
    let was_open = |task: &TaskRow| task.state == TaskState::Canceled;
    if graph.state == GraphState::Canceled && !data.tasks.values().any(was_open) {
        return Err("the graph was canceled after all of its tasks had finished".into());
    }
    let live = data
        .attempts
        .values()
        .filter(|attempt| matches!(attempt.state, AttemptState::Granted | AttemptState::Running));
    if live.count() != users.len() {
        return Err("an attempt is active, but not the current one".into());
    }
    for ((pool, no), slot) in &data.slots {
        let used = users.contains(&(pool.clone(), *no));
        if slot.released_seq.is_none() && used == slot.wake_at.is_some() {
            return Err(format!(
                "slot {pool}/{no}: used {used}, timer {:?}",
                slot.wake_at
            ));
        }
    }
    for link in data.links.values() {
        if link.acked_seq < link.seq && link.wake_at.is_none() {
            return Err(format!("the report for {} has no timer", link.pool_id));
        }
        if link.acked_seq > link.seq {
            return Err(format!(
                "{} confirmed a report that was never sent",
                link.pool_id
            ));
        }
    }
    let expected = graph.acked_seq + 1..graph.next_seq;
    if !data.events.keys().copied().eq(expected.clone()) {
        return Err(format!(
            "the events are {:?}, not {expected:?}",
            data.events.keys()
        ));
    }
    let has_events = !data.events.is_empty() && graph.state != GraphState::Deleting;
    if has_events && graph.feed_wake_at.is_none() {
        return Err("events wait without a timer".into());
    }
    Ok(())
}

/// Checks the rows of a pool.
pub(crate) fn pool(memory: &Memory, unit: &UnitId) -> Result<(), String> {
    let Some(data) = memory.pools.get(unit) else {
        return Ok(());
    };
    let pool = data.pool.as_ref().ok_or("rows without a pool")?;
    for (no, slot) in &data.slots {
        if slot.offered != slot.wake_at.is_some() {
            return Err(format!(
                "slot {no}: offered {}, timer {:?}",
                slot.offered, slot.wake_at
            ));
        }
        if !data.graphs.contains_key(&slot.graph_id) {
            return Err(format!("slot {no} belongs to an unknown graph"));
        }
    }
    for (graph, class) in data.demand.keys() {
        if !data.graphs.contains_key(graph) {
            return Err(format!("the unknown graph {graph} waits in class {class}"));
        }
    }
    if pool.working > pool.capacity {
        return Err(format!(
            "the limit is {} of {}",
            pool.working, pool.capacity
        ));
    }
    let owners: BTreeSet<&Name> = data.demand.values().map(|row| &row.owner).collect();
    if !owners.iter().copied().eq(data.turns.keys()) {
        return Err("the turns do not belong to the waiting owners".into());
    }
    let turns: BTreeSet<i64> = data.turns.values().copied().collect();
    if turns.len() != data.turns.len() {
        return Err("two owners have the same turn".into());
    }
    Ok(())
}

/// The delays of the tasks of a graph.
#[derive(Debug, Default)]
pub(crate) struct Delays {
    /// The time at which the dependencies of each task had finished, and its delay, for each
    /// generation in each incarnation of the graph.
    waiting: BTreeMap<(i64, u32, u32), (i64, i64)>,
}

impl Delays {
    /// The tasks that waited when a backup was made.
    pub fn restored(data: &GraphData) -> Self {
        let created_at = data.graph.as_ref().map_or(0, |graph| graph.created_at);
        let waiting = data.tasks.values().filter(|task| task.is_delayed());
        let waiting = waiting.filter_map(|task| {
            let key = (created_at, task.task_no, task.generation);
            let delay = task.delay_ms.unwrap_or(0);
            Some((key, (task.wake_at? - delay, delay)))
        });
        Self {
            waiting: waiting.collect(),
        }
    }

    /// Checks that no task becomes ready before its delay is over, and that the timer of a task
    /// that waits comes at this moment.
    pub fn check(
        &mut self,
        memory: &Memory,
        unit: &UnitId,
        now: i64,
    ) -> Result<Vec<&'static str>, String> {
        let mut seen = Vec::new();
        let Some((data, graph)) = memory
            .graphs
            .get(unit)
            .and_then(|data| Some((data, data.graph.as_ref()?)))
        else {
            return Ok(seen);
        };
        for task in data.tasks.values() {
            let key = (graph.created_at, task.task_no, task.generation);
            if task.is_delayed() {
                let delay = task
                    .delay_ms
                    // An amendment can remove the delay. The timer then follows at once.
                    .or_else(|| self.waiting.contains_key(&key).then_some(0));
                let delay = delay.ok_or_else(|| format!("{} waits for nothing", task.task_key))?;
                let (began_at, before) = *self.waiting.entry(key).or_insert((now, delay));
                if delay != before {
                    seen.push("delay changed");
                    self.waiting.insert(key, (began_at, delay));
                }
                if task.wake_at != Some(began_at + delay) {
                    return Err(format!(
                        "{} waits until {:?} instead of {began_at} + {delay}",
                        task.task_key, task.wake_at
                    ));
                }
                continue;
            }
            let Some(ready_at) = task.ready_at else {
                continue;
            };
            match self.waiting.get(&key) {
                Some((began_at, delay)) if ready_at == now => {
                    seen.push("delayed");
                    // The transaction that made it ready may also have changed the delay.
                    let delay = task.delay_ms.unwrap_or(0).min(*delay);
                    if ready_at < began_at + delay {
                        return Err(format!(
                            "{} was ready at {ready_at} instead of {began_at} + {delay}",
                            task.task_key
                        ));
                    }
                }
                // This generation has just become ready.
                None if ready_at == now
                    && task.delay_ms.is_some()
                    && graph.revision == task.generation =>
                {
                    return Err(format!("{} did not wait for its delay", task.task_key));
                }
                _ => {}
            }
        }
        Ok(seen)
    }
}

/// When a pool granted its slots.
#[derive(Debug, Default)]
pub(crate) struct Grants {
    times: Vec<i64>,
    /// Number of the first grant that the current rate has counted.
    since: usize,
    /// How much later than granted the pool may count a slot, because it was granted under earlier
    /// rates with longer parts.
    unknown: i64,
}

impl Grants {
    /// Starts to count again.
    pub fn forget(&mut self) {
        self.since = self.times.len();
    }

    /// Records slots.
    pub fn add(&mut self, slots: usize, now: i64) {
        self.times.extend(std::iter::repeat_n(now, slots));
    }

    /// Checks that no period contains more slots than the rate allows. Returns whether the pool may
    /// leave slots free because of its rate.
    fn check(
        &mut self,
        before: &PoolRow,
        pool: &PoolRow,
        granted: usize,
        now: i64,
    ) -> Result<bool, String> {
        let part = |rate: Option<pool::Rate>| rate.map_or(0, |rate| rate.per_ms / 20 + 1);
        if before.rate() != pool.rate() {
            self.unknown += part(before.rate());
        }
        let period = |row: &PoolRow| row.rate().map_or(0, |rate| rate.per_ms);
        if period(before) < period(pool) {
            // The pool has already forgotten a part of this period.
            self.forget();
        }
        self.add(granted, now);
        let Some(rate) = pool.rate() else {
            return Ok(false);
        };
        let slots = rate.slots as usize;
        let within = |times: &[i64], period| times.iter().filter(|at| now - **at < period).count();
        let recent = within(&self.times[self.since..], rate.per_ms);
        if granted > 0 && recent > slots {
            return Err(format!("{recent} slots within {} ms", rate.per_ms));
        }
        // The pool counts slots together that it grants shortly after each other.
        let longest = rate.per_ms + part(pool.rate()) + self.unknown;
        Ok(within(&self.times, longest) >= slots)
    }
}

/// Checks the slots that a transaction of a pool has granted, and those that it left free.
/// Returns what should be counted.
#[allow(clippy::too_many_lines, reason = "one check after the other")]
pub(crate) fn grants(
    before: &PoolRow,
    data: &PoolData,
    events: &[pool::Event],
    times: &mut Grants,
    now: i64,
) -> Result<Vec<&'static str>, String> {
    let pool = data.pool.as_ref().ok_or("rows without a pool")?;
    let mut seen = Vec::new();
    let granted = data.slots.range(before.next_slot..).count();
    let is_at_rate = times.check(before, pool, granted, now)?;
    let used = data.slots.len();
    if granted > 0 && used > pool.working as usize {
        return Err(format!("{used} slots are in use of {}", pool.working));
    }
    let limit = pool
        .max_per_owner
        .map_or(usize::MAX, |slots| slots as usize);
    let slots_of = |owner: &Name| data.slots.values().filter(|s| s.owner == *owner).count();
    for (_, slot) in data.slots.range(before.next_slot..) {
        let slots = slots_of(&slot.owner);
        if slots > limit {
            return Err(format!("{} got one of {slots} slots", slot.owner));
        }
    }
    // Graphs that do not answer while they could accept an offer.
    let is_unanswered = |slot: &PoolSlotRow| slot.offered && now - slot.granted_at >= OFFER_AGE;
    let silent: BTreeSet<&Name> = data
        .slots
        .values()
        .filter(|slot| is_unanswered(slot))
        .map(|slot| &slot.graph_id)
        .collect();
    for (no, slot) in data.slots.range(before.next_slot..) {
        if silent.contains(&slot.graph_id) {
            return Err(format!(
                "{} got slot {no}, but does not answer",
                slot.graph_id
            ));
        }
    }
    if !silent.is_empty() && granted > 0 {
        seen.push("passed over a silent graph");
    }
    let waiting = data.demand.iter().filter(|((graph, class), row)| {
        if silent.contains(graph) {
            return false;
        }
        let offers = data
            .slots
            .values()
            .filter(|slot| slot.offered && slot.graph_id == *graph && slot.class == *class);
        row.waiting as usize > offers.count()
    });
    let age = |graph: &Name| (data.graphs[graph].incarnation, graph.clone());
    for (no, slot) in data.slots.range(before.next_slot..) {
        for ((graph, class), row) in waiting.clone() {
            if row.owner != slot.owner || *class != slot.class || *graph == slot.graph_id {
                continue;
            }
            if age(graph) < age(&slot.graph_id) {
                return Err(format!("the older graph {graph} waits for slot {no}"));
            }
            seen.push("older graph first");
        }
    }
    // Only success resets the failures, so this pool has opened because its trials went on.
    let opened =
        before.state == PoolState::Probing && pool.state == PoolState::Open && pool.failures >= 10;
    let is_probing = pool.state == PoolState::Probing;
    let old = pool.epoch_slot..before.next_slot.max(pool.epoch_slot);
    let trials = data.slots.range(old).map(|(_, slot)| slot);
    let trials: Vec<_> = trials.filter(|slot| !is_unanswered(slot)).collect();
    if granted > 0 && (is_probing || opened) {
        if granted > trials.len().max(1) {
            return Err(format!("{granted} new trials follow {}", trials.len()));
        }
        if trials
            .iter()
            .any(|slot| slot.offered || now - slot.granted_at < 60_000)
        {
            return Err("new trials came before the others were held for a minute".into());
        }
        if opened {
            seen.push("opened by trials");
        } else if !trials.is_empty() {
            seen.push("more trials");
        }
    }
    let (at_limit, below): (Vec<_>, Vec<_>) =
        waiting.partition(|(_, row)| slots_of(&row.owner) >= limit);
    // The offers of a closed graph disappear only after the slots were handed out.
    let is_closing = events
        .iter()
        .any(|event| matches!(event, pool::Event::Report(report) if report.closed));
    if used >= pool.working as usize || is_closing {
        return Ok(seen);
    }
    // Reserved slots stay free, but never all of them.
    if !data.classes.is_empty() && used > 0 {
        return Ok(seen);
    }
    if !at_limit.is_empty() && pool.state == PoolState::Open {
        seen.push("owner at its limit");
    }
    let may_grant = pool.state == PoolState::Open
        || is_probing
            && granted == 0
            && pool.state_until.is_none()
            && trials.iter().all(|slot| !slot.offered);
    if may_grant && !below.is_empty() && is_at_rate {
        if pool.rate_until.is_none_or(|at| at <= now) {
            return Err("the rate holds tasks back without a timer".into());
        }
        seen.push("held back by the rate");
    } else if may_grant && !below.is_empty() {
        return Err("a slot stays free although a task may have it".into());
    }
    Ok(seen)
}

/// Whether nothing is left to do.
pub(crate) fn is_quiet(world: &mut World<'_>) -> bool {
    if !world.app.is_idle() || !world.executors.are_idle() {
        return false;
    }
    let memory = world.store.memory();
    let graphs = memory.graphs.values().all(|data| {
        data.graph.as_ref().is_some_and(|graph| {
            matches!(graph.state, GraphState::Settled | GraphState::Canceled)
                && graph.acked_seq == graph.last_seq()
        }) && data.slots.is_empty()
            && data.links.values().all(|link| link.acked_seq == link.seq)
    });
    graphs
        && memory
            .pools
            .values()
            .all(|data| data.slots.is_empty() && data.demand.is_empty())
}

/// Checks that the run came to rest, that every outcome was announced, and that amended graphs
/// equal new ones.
pub(crate) fn at_the_end(world: &mut World<'_>) -> Result<(), String> {
    if !is_quiet(world) {
        return Err(format!("the run does not come to rest: {}", summary(world)));
    }
    let graphs: Vec<_> = world
        .store
        .memory()
        .graphs
        .iter()
        .map(|(id, data)| (id.clone(), data.clone()))
        .collect();
    for (unit, data) in graphs {
        let Some(row) = &data.graph else { continue };
        let feed = feed(world, row);
        if row.state == GraphState::Settled && feed.settled != Some(row.revision) {
            return Err(format!(
                "{unit}: revision {} settled, but the last event names {:?}",
                row.revision, feed.settled
            ));
        }
        for task in data.tasks.values() {
            let expected = match task.state {
                TaskState::Canceled => None,
                state => Some(format!("task.{state}")),
            };
            let seen = feed.outcomes.get(&(task.task_key.clone(), task.generation));
            if seen != expected.as_ref() {
                return Err(format!(
                    "{unit}: {} is {} in generation {}, but the event was {seen:?}",
                    task.task_key, task.state, task.generation
                ));
            }
        }
        if world.config.exact && row.state == GraphState::Settled {
            let want = world.app.graphs.iter().find(|graph| graph.id == unit.name);
            let want = want.map_or_default(|graph| graph.want.clone());
            compare(&data, &want).map_err(|message| format!("{unit}: {message}"))?;
            world.count("compared");
        }
    }
    Ok(())
}

/// Everything that the application knows about a graph. After a restore, the feed starts again
/// under a new incarnation, and the application recognizes generations that it already has.
fn feed(world: &World<'_>, row: &GraphRow) -> Feed {
    let (id, incarnation) = (&row.graph_id, row.incarnation);
    if !world.config.restore {
        return world
            .app
            .feeds
            .get(&(id.clone(), incarnation))
            .cloned()
            .unwrap_or_default();
    }
    let mut all = Feed::default();
    for ((graph, incarnation), feed) in &world.app.feeds {
        // Earlier incarnations belong to another graph with the same ID.
        if graph == id && *incarnation >= row.created_at {
            all.outcomes.extend(feed.outcomes.clone());
            all.settled = feed.settled.or(all.settled);
        }
    }
    all
}

/// Compares a graph with the outcome that a new graph with the same definition has.
fn compare(data: &GraphData, want: &BTreeMap<Name, TaskSpec>) -> Result<(), String> {
    type Outcome = (TaskState, Option<(String, Hash)>);
    fn evaluate(
        key: &Name,
        want: &BTreeMap<Name, TaskSpec>,
        known: &mut BTreeMap<Name, Outcome>,
    ) -> Outcome {
        if let Some(outcome) = known.get(key) {
            return outcome.clone();
        }
        let spec = &want[key];
        let mut after = spec.after.clone();
        after.sort_by(|a, b| a.key.cmp(&b.key));
        let inputs: Vec<_> = after
            .iter()
            .map(|dep| {
                let (state, result) = evaluate(&dep.key, want, known);
                (dep, state, result.map(|(_, digest)| digest))
            })
            .collect();
        let skipped = inputs.iter().any(|(dep, state, _)| {
            dep.on == Condition::Succeeded && *state != TaskState::Succeeded
        });
        let outcome = if skipped {
            (TaskState::Skipped, None)
        } else if &*spec.kind == "bad" {
            (TaskState::Failed, None)
        } else {
            let payload = String::from_utf8_lossy(&spec.payload).into_owned();
            let inputs: Vec<_> = inputs
                .into_iter()
                .map(|(dep, state, digest)| (dep.key.clone(), state, digest))
                .collect();
            let text = output(&spec.kind, &payload, &inputs);
            let digest = digest(&spec.kind, &text);
            (TaskState::Succeeded, Some((text, digest)))
        };
        known.insert(key.clone(), outcome.clone());
        outcome
    }
    if data.tasks.len() != want.len() {
        return Err(format!(
            "it has {} tasks instead of {}",
            data.tasks.len(),
            want.len()
        ));
    }
    let mut known = BTreeMap::new();
    for (key, spec) in want {
        let (state, result) = evaluate(key, want, &mut known);
        let task = data.task(key).ok_or_else(|| format!("{key} is missing"))?;
        let stored = data.bodies[&task.task_no].result.as_ref();
        let stored = stored.map(|bytes| String::from_utf8_lossy(bytes).into_owned());
        let equal = task.state == state
            && result.is_none_or(|(text, digest)| {
                // A reused result of the kind `const` can come from other inputs.
                task.result_digest == Some(digest)
                    && (&*spec.kind == "const" || stored.as_ref() == Some(&text))
            });
        if !equal {
            return Err(format!(
                "{key} is {} with {stored:?}, but in a new graph it is {state}",
                task.state
            ));
        }
    }
    Ok(())
}

fn summary(world: &mut World<'_>) -> String {
    let idle = world.app.is_idle();
    let mut parts = vec![format!("application idle: {idle}")];
    let memory = world.store.memory();
    for (id, data) in &memory.graphs {
        let Some(graph) = &data.graph else { continue };
        let tasks: Vec<String> = data
            .tasks
            .values()
            .map(|t| format!("{}={}", t.task_key, t.state))
            .collect();
        parts.push(format!(
            "{} {} events {}/{} slots {:?} links {:?} [{}]",
            id.name,
            graph.state,
            graph.acked_seq,
            graph.last_seq(),
            data.slots.values(),
            data.links.values(),
            tasks.join(" "),
        ));
    }
    for (id, data) in &memory.pools {
        parts.push(format!(
            "{} {:?} slots {:?}",
            id.name, data.pool, data.slots
        ));
    }
    parts.join("\n    ")
}
