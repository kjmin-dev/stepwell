//! Submissions and amendments: validation, affected tasks and new generations.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use super::machine::Graph;
use super::types::{
    Amendment, Code, Dependency, Detail, Note, Reject, Reply, Rows, Submission, TaskSpec,
};
use crate::constants::{
    CLASSES, MAX_AMENDMENTS, MAX_ATTEMPTS, MAX_DELAY, MAX_DEPENDENCIES, MAX_PAYLOAD, MAX_POOLS,
    MAX_RETAIN, MAX_TASKS, MAX_TRIES,
};
use crate::hash::{self, Hash, Hasher};
use crate::model::{Condition, EdgeRow, GraphState, TaskRow, TaskState};
use crate::{Name, Unit};

/// Longest list of task keys in an error.
const LISTED: usize = 20;

/// A task from `put` with everything that is derived from it.
struct Put {
    no: u32,
    is_new: bool,
    spec: TaskSpec,
    hash: Hash,
}

/// Dependencies of a task in key order.
type Parents = Vec<(u32, Condition)>;

impl Graph {
    pub(super) fn submit(
        &mut self,
        mut submission: Submission,
        rows: &Rows,
    ) -> Result<Reply, Reject> {
        check_specs(&mut submission.tasks)?;
        if !(0..=MAX_RETAIN).contains(&submission.retain_ms) {
            return Err(Reject::new(
                Code::InvalidRequest,
                format!("retain_ms has to be between 0 and {MAX_RETAIN}"),
            ));
        }
        let hashes: Vec<Hash> = submission.tasks.iter().map(spec_hash).collect();
        let request = submission_hash(&submission, &hashes);
        if let Some(graph) = self.work.graph() {
            if graph.state == GraphState::Deleting {
                return Err(Reject::new(
                    Code::GraphDeleting,
                    "the previous graph with this ID is still being deleted",
                ));
            }
            return if stored(rows, 1) == Some(request) {
                Ok(self.applied(true))
            } else {
                Err(Reject::new(
                    Code::GraphExists,
                    "another graph with this ID exists",
                ))
            };
        }
        check_limits(submission.tasks.len(), &submission.tasks)?;
        self.create(&submission);
        let count = submission.tasks.len();
        let created = self
            .change(submission.tasks, hashes, &[], &[], request)
            .map(|_| self.applied(false));
        if created.is_err() {
            self.forget();
        } else {
            self.notes.push(Note::Submitted { tasks: count });
        }
        created
    }

    /// Drops the row of a graph that could not be created.
    fn forget(&mut self) {
        let fresh = Graph::new(self.id.clone(), Vec::new(), self.context);
        self.work = fresh.work;
    }

    pub(super) fn amend(&mut self, mut amendment: Amendment, rows: &Rows) -> Result<Reply, Reject> {
        let graph = self.visible()?;
        let (state, revision) = (graph.state, graph.revision);
        check_specs(&mut amendment.put)?;
        let hashes: Vec<Hash> = amendment.put.iter().map(spec_hash).collect();
        let request = amendment_hash(&amendment, &hashes);
        if amendment.base_revision != revision {
            let next = amendment.base_revision.saturating_add(1);
            if amendment.base_revision > 0 && stored(rows, next) == Some(request) {
                return Ok(self.applied(true));
            }
            return Err(Reject {
                code: Code::RevisionConflict,
                message: format!("current revision is {revision}"),
                detail: Detail::Revision(revision),
            });
        }
        if state == GraphState::Canceled {
            return Err(Reject::new(
                Code::GraphCanceled,
                "a canceled graph cannot be amended",
            ));
        }
        if revision > MAX_AMENDMENTS {
            return Err(Reject::tasks(
                format!("a graph can be amended {MAX_AMENDMENTS} times"),
                Vec::new(),
            ));
        }
        let affected = self.change(
            amendment.put,
            hashes,
            &amendment.remove,
            &amendment.rerun,
            request,
        )?;
        self.notes.push(Note::Amended {
            revision: revision + 1,
            affected,
        });
        Ok(self.applied(false))
    }

    fn applied(&self, replayed: bool) -> Reply {
        let graph = self.work.graph().expect("the graph exists");
        Reply::Applied {
            incarnation: graph.incarnation,
            revision: graph.revision,
            replayed,
        }
    }

    /// Applies a change to the loaded graph and returns the number of affected tasks. An error
    /// leaves every row as it was.
    fn change(
        &mut self,
        put: Vec<TaskSpec>,
        hashes: Vec<Hash>,
        remove: &[Name],
        rerun: &[Name],
        request: Hash,
    ) -> Result<usize, Reject> {
        // Validate the resulting graph.
        let mut next_task = self.work.graph().expect("the graph exists").next_task;
        let mut puts = Vec::with_capacity(put.len());
        let mut numbers = HashMap::with_capacity(put.len());
        let mut repeated = Vec::new();
        for (spec, hash) in put.into_iter().zip(hashes) {
            let known = self.work.task_no(&spec.key);
            let no = known.unwrap_or_else(|| {
                next_task += 1;
                next_task - 1
            });
            if numbers.insert(spec.key.clone(), no).is_some() {
                repeated.push(spec.key.clone());
            }
            puts.push(Put {
                no,
                is_new: known.is_none(),
                spec,
                hash,
            });
        }
        fail_if("these keys appear more than once in the request", repeated)?;
        let mut removed = BTreeSet::new();
        let mut unknown = Vec::new();
        for key in remove {
            match self.work.task_no(key) {
                Some(no) => {
                    removed.insert(no);
                }
                None => unknown.push(key.clone()),
            }
        }
        fail_if("these tasks to remove do not exist", unknown)?;
        let both = remove
            .iter()
            .filter(|key| numbers.contains_key(*key))
            .cloned()
            .collect();
        fail_if("these tasks are both in put and in remove", both)?;
        let number = |key: &Name| {
            numbers
                .get(key)
                .copied()
                .or_else(|| self.work.task_no(key).filter(|no| !removed.contains(no)))
        };
        let missing = rerun
            .iter()
            .filter(|key| number(key).is_none())
            .cloned()
            .collect();
        fail_if("these tasks to run again do not exist", missing)?;
        let reruns: BTreeSet<u32> = rerun.iter().filter_map(number).collect();
        let parents = self.resulting_edges(&puts, &removed, number)?;
        check_sizes(&parents, self.pools(&puts, &removed))?;
        let children = invert(&parents);
        if let Some(cycle) = find_cycle(&parents, &children) {
            let keys = cycle.into_iter().map(|no| self.key(no, &puts)).collect();
            return Err(Reject::tasks("these tasks depend on each other", keys));
        }

        // Everything is valid. From here on, rows change.
        let mut seeds: BTreeSet<u32> = reruns.clone();
        for no in &removed {
            self.withdraw(*no);
            self.work.delete_task(*no);
        }
        for put in puts {
            let no = put.no;
            if self.store(put, &parents) {
                seeds.insert(no);
            }
        }
        let affected = reachable(seeds, &children);
        let row = self.work.graph_mut();
        row.next_task = next_task;
        row.revision += 1;
        row.state = GraphState::Active;
        row.settled_at = None;
        let revision = row.revision;
        self.work.insert_revision(revision, request, self.now());
        for no in &affected {
            self.reset(*no, revision, reruns.contains(no));
        }
        for no in &affected {
            self.count_and_resolve(*no, &parents[no]);
        }
        let open = self
            .work
            .tasks()
            .filter(|task| !task.state.is_finished())
            .count();
        self.work.graph_mut().open_tasks = u32::try_from(open).expect("a graph is small");
        // The edges may have changed, so later events of this transaction read them again.
        self.work.edges.clear();
        self.work.dependents.clear();
        Ok(affected.len())
    }

    fn key(&self, no: u32, puts: &[Put]) -> Name {
        let known = self.work.task(no).map(|task| &task.task_key);
        let added = || {
            puts.iter()
                .find(|put| put.no == no)
                .map(|put| &put.spec.key)
        };
        known.or_else(added).expect("the task is known").clone()
    }

    /// The dependencies of every task after the change.
    fn resulting_edges(
        &self,
        puts: &[Put],
        removed: &BTreeSet<u32>,
        number: impl Fn(&Name) -> Option<u32>,
    ) -> Result<BTreeMap<u32, Parents>, Reject> {
        let mut parents = BTreeMap::new();
        let mut missing = BTreeSet::new();
        for task in self
            .work
            .tasks()
            .filter(|task| !removed.contains(&task.task_no))
        {
            let edges = self.work.edges.get(&task.task_no);
            let list: Parents = edges
                .into_iter()
                .flatten()
                .map(|(no, on)| (*no, *on))
                .collect();
            parents.insert(task.task_no, list);
        }
        for put in puts {
            let mut list = Parents::with_capacity(put.spec.after.len());
            for dependency in &put.spec.after {
                match number(&dependency.key) {
                    Some(no) => list.push((no, dependency.on)),
                    None => {
                        missing.insert(dependency.key.clone());
                    }
                }
            }
            parents.insert(put.no, list);
        }
        if !missing.is_empty() {
            return Err(Reject::tasks(
                "these dependencies do not exist",
                missing.into_iter().take(LISTED).collect(),
            ));
        }
        if !removed.is_empty() {
            let orphans: Vec<Name> = parents
                .iter()
                .filter(|(_, list)| list.iter().any(|(no, _)| removed.contains(no)))
                .take(LISTED)
                .map(|(no, _)| self.key(*no, puts))
                .collect();
            fail_if("these tasks depend on a removed task", orphans)?;
        }
        Ok(parents)
    }

    fn pools(&self, puts: &[Put], removed: &BTreeSet<u32>) -> usize {
        let replaced: HashSet<u32> = puts.iter().map(|put| put.no).collect();
        let kept = self
            .work
            .tasks()
            .filter(|task| !removed.contains(&task.task_no) && !replaced.contains(&task.task_no))
            .map(|task| &task.pool_id);
        puts.iter()
            .map(|put| &put.spec.pool)
            .chain(kept)
            .collect::<HashSet<_>>()
            .len()
    }

    /// Ends the current attempt and tells the pool that the task no longer waits.
    fn withdraw(&mut self, no: u32) {
        self.supersede(no);
        let task = self.work.task(no).expect("the task was loaded");
        if task.state == TaskState::Ready {
            let pool = task.pool_id.clone();
            self.touch_now(&pool);
        }
    }

    /// Stores a definition. Returns whether the task has to run again because of it.
    fn store(&mut self, put: Put, parents: &BTreeMap<u32, Parents>) -> bool {
        let Put {
            no,
            is_new,
            spec,
            hash,
        } = put;
        let edges: Vec<EdgeRow> = parents[&no]
            .iter()
            .map(|(parent, on)| EdgeRow {
                child: no,
                parent: *parent,
                on: *on,
            })
            .collect();
        let known = spec.known.as_ref();
        let (result_hash, result_digest) = known.map(|k| (k.inputs, k.digest)).unzip();
        if is_new {
            self.work.insert_task(
                TaskRow {
                    task_no: no,
                    task_key: spec.key,
                    kind: spec.kind,
                    pool_id: spec.pool,
                    class: spec.class,
                    max_tries: spec.max_tries,
                    max_attempts: spec.max_attempts,
                    delay_ms: spec.delay_ms,
                    spec_hash: hash,
                    generation: 0,
                    state: TaskState::Blocked,
                    deps_left: 0,
                    tries: 0,
                    attempts: 0,
                    last_attempt: None,
                    ready_at: None,
                    wake_at: None,
                    inputs_hash: None,
                    result_hash,
                    result_digest,
                },
                spec.payload,
            );
            self.work.set_edges(no, false, &edges);
            if let Some(known) = spec.known {
                self.work.set_result(no, known.result);
            }
            return true;
        }
        let task = self.work.task(no).expect("the task was loaded");
        let changed = task.spec_hash != hash;
        let moved = task.pool_id != spec.pool || task.class != spec.class;
        let limits = (spec.max_tries, spec.max_attempts);
        let same_limits = (task.max_tries, task.max_attempts) == limits;
        if !changed && !moved && same_limits && task.delay_ms == spec.delay_ms {
            return false;
        }
        if task.is_delayed() {
            // The new delay counts from the same moment as the old one.
            let difference = spec.delay_ms.unwrap_or(0) - task.delay_ms.unwrap_or(0);
            let wake_at = task.wake_at.map(|at| at + difference);
            self.work.task_mut(no).wake_at = wake_at;
        }
        let task = self.work.task(no).expect("the task was loaded");
        if moved && task.state == TaskState::Ready {
            let old = task.pool_id.clone();
            self.touch_now(&old);
            self.touch_now(&spec.pool);
        }
        let task = self.work.task_spec_mut(no);
        task.kind = spec.kind;
        task.pool_id = spec.pool;
        task.class = spec.class;
        (task.max_tries, task.max_attempts) = limits;
        task.delay_ms = spec.delay_ms;
        task.spec_hash = hash;
        if changed {
            if let Some(known) = spec.known {
                (task.result_hash, task.result_digest) = (result_hash, result_digest);
                self.work.set_result(no, known.result);
            }
            self.work.set_payload(no, spec.payload);
            self.work.set_edges(no, true, &edges);
        }
        changed
    }

    /// Starts a new generation.
    fn reset(&mut self, no: u32, revision: u32, forget: bool) {
        self.withdraw(no);
        let task = self.work.task_mut(no);
        task.state = TaskState::Blocked;
        task.generation = revision;
        task.tries = 0;
        task.attempts = 0;
        task.ready_at = None;
        task.wake_at = None;
        task.inputs_hash = None;
        if forget {
            task.result_hash = None;
        }
    }

    /// Counts the open dependencies. A task without any becomes ready at once if that needs no
    /// further rows, and otherwise in a follow-up.
    fn count_and_resolve(&mut self, no: u32, parents: &Parents) {
        let state = |parent: &u32| self.work.task(*parent).expect("a dependency exists");
        let left = parents
            .iter()
            .filter(|(parent, _)| !state(parent).state.is_finished())
            .count();
        let mut ready = None;
        if left == 0 {
            let mut list: Vec<_> = parents.iter().map(|(no, on)| (state(no), *on)).collect();
            list.sort_unstable_by(|a, b| a.0.task_key.cmp(&b.0.task_key));
            let runs = list.iter().all(|(parent, on)| {
                *on == Condition::Settled || parent.state == TaskState::Succeeded
            });
            let task = self.work.task(no).expect("the task was loaded");
            let inputs = hash::inputs_hash(
                &task.spec_hash,
                list.iter()
                    .map(|(task, _)| (task.task_key.as_str(), task.state, task.result_digest)),
            );
            ready = (runs && task.result_hash != Some(inputs)).then_some(inputs);
        }
        let task = self.work.task_mut(no);
        task.deps_left = u32::try_from(left).expect("a graph is small");
        match ready {
            Some(inputs) => {
                task.inputs_hash = Some(inputs);
                self.begin(no);
            }
            None if left == 0 => self.resolve_later(no),
            None => {}
        }
    }
}

fn stored(rows: &Rows, revision: u32) -> Option<Hash> {
    rows.revisions
        .iter()
        .find(|(no, _)| *no == revision)
        .map(|(_, hash)| *hash)
}

fn fail_if(message: &str, mut keys: Vec<Name>) -> Result<(), Reject> {
    if keys.is_empty() {
        return Ok(());
    }
    keys.truncate(LISTED);
    Err(Reject::tasks(message, keys))
}

/// Checks each definition on its own and sorts its dependencies by key.
fn check_specs(specs: &mut [TaskSpec]) -> Result<(), Reject> {
    for spec in specs {
        let problem = if spec.class >= CLASSES {
            Some((
                Code::InvalidRequest,
                format!("class has to be between 0 and {}", CLASSES - 1),
            ))
        } else if !(1..=MAX_TRIES).contains(&spec.max_tries) {
            Some((
                Code::InvalidRequest,
                format!("max_tries has to be between 1 and {MAX_TRIES}"),
            ))
        } else if !(1..=MAX_ATTEMPTS).contains(&spec.max_attempts) {
            Some((
                Code::InvalidRequest,
                format!("max_attempts has to be between 1 and {MAX_ATTEMPTS}"),
            ))
        } else if spec
            .delay_ms
            .is_some_and(|delay| !(1..=MAX_DELAY).contains(&delay))
        {
            Some((
                Code::InvalidRequest,
                format!("delay_ms has to be between 1 and {MAX_DELAY}"),
            ))
        } else if spec.payload.len() > MAX_PAYLOAD {
            Some((
                Code::TooLarge,
                format!("a payload can have {MAX_PAYLOAD} bytes"),
            ))
        } else {
            None
        };
        if let Some((code, message)) = problem {
            return Err(Reject {
                code,
                message: format!("{message} (task {})", spec.key),
                detail: Detail::Tasks(vec![spec.key.clone()]),
            });
        }
        spec.after.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        if spec.after.windows(2).any(|pair| pair[0].key == pair[1].key) {
            return Err(Reject::tasks(
                "this task names a dependency more than once",
                vec![spec.key.clone()],
            ));
        }
    }
    Ok(())
}

fn check_limits(tasks: usize, specs: &[TaskSpec]) -> Result<(), Reject> {
    let edges = specs.iter().map(|spec| spec.after.len()).sum();
    limit("tasks", tasks, MAX_TASKS)?;
    limit("dependencies", edges, MAX_DEPENDENCIES)
}

fn check_sizes(parents: &BTreeMap<u32, Parents>, pools: usize) -> Result<(), Reject> {
    limit("tasks", parents.len(), MAX_TASKS)?;
    limit(
        "dependencies",
        parents.values().map(Vec::len).sum(),
        MAX_DEPENDENCIES,
    )?;
    limit("different pools", pools, MAX_POOLS)
}

fn limit(what: &str, count: usize, limit: usize) -> Result<(), Reject> {
    if count <= limit {
        return Ok(());
    }
    Err(Reject::tasks(
        format!("the graph would have {count} {what}; the limit is {limit}"),
        Vec::new(),
    ))
}

fn spec_hash(spec: &TaskSpec) -> Hash {
    let dependencies = spec
        .after
        .iter()
        .map(|Dependency { key, on }| (key.as_str(), *on));
    hash::spec_hash(&spec.kind, &spec.payload, dependencies)
}

fn add_task(hasher: &mut Hasher, spec: &TaskSpec, hash: &Hash) {
    hasher
        .fields()
        .text(&spec.key)
        .text(&spec.pool)
        .int(i64::from(spec.class))
        .int(i64::from(spec.max_tries))
        .int(i64::from(spec.max_attempts))
        .bytes(hash.as_bytes());
    // Both lists were added later and have a name. No other list has a hash in the same place, so
    // they cannot be confused with the next task.
    if let Some(delay) = spec.delay_ms {
        hasher.fields().text("delay").int(delay);
    }
    if let Some(known) = &spec.known {
        hasher
            .fields()
            .text("known")
            .bytes(Hash::of_bytes(&known.result).as_bytes())
            .bytes(known.digest.as_bytes())
            .bytes(known.inputs.as_bytes());
    }
}

fn submission_hash(submission: &Submission, hashes: &[Hash]) -> Hash {
    let mut request = Hasher::new("stepwell.submit.1");
    request.fields().text(&submission.owner);
    match &submission.sink {
        Some(sink) => request.fields().text(sink),
        None => request.fields().missing(),
    };
    request.fields().int(submission.retain_ms);
    for (spec, hash) in submission.tasks.iter().zip(hashes) {
        add_task(&mut request, spec, hash);
    }
    request.finish()
}

fn amendment_hash(amendment: &Amendment, hashes: &[Hash]) -> Hash {
    let mut request = Hasher::new("stepwell.amend.1");
    request.fields().int(i64::from(amendment.base_revision));
    for (spec, hash) in amendment.put.iter().zip(hashes) {
        request.fields().text("put");
        add_task(&mut request, spec, hash);
    }
    for key in &amendment.remove {
        request.fields().text("remove").text(key);
    }
    for key in &amendment.rerun {
        request.fields().text("rerun").text(key);
    }
    request.finish()
}

fn invert(parents: &BTreeMap<u32, Parents>) -> HashMap<u32, Vec<u32>> {
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    for (child, list) in parents {
        for (parent, _) in list {
            children.entry(*parent).or_default().push(*child);
        }
    }
    children
}

fn reachable(seeds: BTreeSet<u32>, children: &HashMap<u32, Vec<u32>>) -> BTreeSet<u32> {
    let mut queue: VecDeque<u32> = seeds.iter().copied().collect();
    let mut found = seeds;
    while let Some(no) = queue.pop_front() {
        for child in children.get(&no).into_iter().flatten() {
            if found.insert(*child) {
                queue.push_back(*child);
            }
        }
    }
    found
}

/// Returns the tasks of one cycle, at most [`LISTED`].
fn find_cycle(
    parents: &BTreeMap<u32, Parents>,
    children: &HashMap<u32, Vec<u32>>,
) -> Option<Vec<u32>> {
    let mut left: BTreeMap<u32, usize> = parents.iter().map(|(no, p)| (*no, p.len())).collect();
    let mut free: Vec<u32> = left
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(no, _)| *no)
        .collect();
    while let Some(no) = free.pop() {
        left.remove(&no);
        for child in children.get(&no).into_iter().flatten() {
            if let Some(count) = left.get_mut(child) {
                *count -= 1;
                if *count == 0 {
                    free.push(*child);
                }
            }
        }
    }
    // Every remaining task has a remaining dependency, so following them ends in a cycle.
    let mut path = vec![*left.keys().next()?];
    let mut position: HashMap<u32, usize> = HashMap::from([(path[0], 0)]);
    loop {
        let last = path[path.len() - 1];
        let (next, _) = parents[&last]
            .iter()
            .find(|(parent, _)| left.contains_key(parent))?;
        if let Some(start) = position.get(next) {
            let mut cycle = path.split_off(*start);
            cycle.truncate(LISTED);
            return Some(cycle);
        }
        position.insert(*next, path.len());
        path.push(*next);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "page-1/render";

    fn name(text: &str) -> Name {
        Name::new(text).unwrap()
    }

    fn render(class: u8) -> TaskSpec {
        TaskSpec {
            key: name(A),
            kind: name("render"),
            pool: name("render-api"),
            class,
            max_tries: 5,
            max_attempts: 50,
            delay_ms: None,
            after: Vec::new(),
            payload: (*br#"{"page":1}"#).into(),
            known: None,
        }
    }

    fn hex(hash: Hash) -> String {
        format!("01{}", &hash.to_text()[7..])
    }

    #[test]
    fn test_vectors() {
        let book = TaskSpec {
            key: name("book"),
            kind: name("bind"),
            pool: name("cpu"),
            class: 2,
            max_tries: 5,
            max_attempts: 50,
            delay_ms: None,
            after: vec![Dependency {
                key: name(A),
                on: Condition::Settled,
            }],
            payload: (*br#"{"format":"pdf"}"#).into(),
            known: None,
        };
        let submission = Submission {
            owner: name("user-42"),
            sink: Some(name("app")),
            retain_ms: 604_800_000,
            tasks: vec![render(2), book],
        };
        let hashes: Vec<Hash> = submission.tasks.iter().map(spec_hash).collect();
        assert_eq!(
            hex(submission_hash(&submission, &hashes)),
            "01f9dc1ac7320ba89eb56dfb756f2103a2d80e95407b9f576ba14a9b995d82342f"
        );
        let mut later = submission.clone();
        later.tasks[0].delay_ms = Some(60_000);
        assert_eq!(
            hex(submission_hash(&later, &hashes)),
            "0170b911753ef485c97a17809fe240f2bebbd7e03c30ef59466bbd55db852a5529"
        );
        let amendment = Amendment {
            base_revision: 1,
            put: vec![render(0)],
            remove: Vec::new(),
            rerun: vec![name("book")],
        };
        assert_eq!(
            hex(amendment_hash(&amendment, &[spec_hash(&render(0))])),
            "0101dadbe713579b31477ee9238483a15f30b5501aa1c8486848ea6c71078bff0b"
        );
    }

    #[test]
    fn a_cycle_is_found_behind_other_tasks() {
        let edges = [
            (1, vec![]),
            (2, vec![1, 5]),
            (3, vec![2]),
            (4, vec![3]),
            (5, vec![4]),
            (6, vec![5]),
        ];
        let parents: BTreeMap<u32, Parents> = edges
            .into_iter()
            .map(|(no, list)| {
                (
                    no,
                    list.into_iter().map(|p| (p, Condition::Settled)).collect(),
                )
            })
            .collect();
        let mut cycle = find_cycle(&parents, &invert(&parents)).unwrap();
        cycle.sort_unstable();
        assert_eq!(cycle, [2, 3, 4, 5]);
    }
}
