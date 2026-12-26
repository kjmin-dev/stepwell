// Puts one deliberate error at a time into a copy of the core and checks that the simulator or a
// unit test notices it. docs/testing.md#testing-the-tests explains why. With an argument like 2/3,
// it tries the second third of the errors.
import { spawnSync } from "node:child_process";
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const graph = "crates/stepwell-core/src/graph";
const pool = "crates/stepwell-core/src/pool.rs";
const errors = [
  ["ignore last_slot", `${graph}/attempt.rs`, "if offer.slot <= last_slot {", "if false {"],
  ["release the slot of a superseded attempt at once", `${graph}/machine.rs`, "self.work.slot_mut(&pool, slot).wake_at = Some(lease);", "let _ = lease; self.release(&pool, slot, Outcome::Lost);"],
  ["admit a second executor", `${graph}/attempt.rs`, "if attempt.executor.as_ref() != Some(&caller.executor) {\n                    return Err(Reject::new(\n                        Code::AlreadyStarted", "if false {\n                    return Err(Reject::new(\n                        Code::AlreadyStarted"],
  ["store a follow-up without a timer", `${graph}/machine.rs`, "row.deps_left = 0;\n                    row.wake_at = Some(now);", "row.deps_left = 0;"],
  ["apply a report with an old number", pool, "Some(known) if known.seq >= report.seq => {", "Some(known) if known.seq == i64::MAX => {"],
  ["reuse a result without comparing hashes", `${graph}/machine.rs`, "if row.result_hash == Some(inputs) {", "if row.result_hash.is_some() {"],
  ["run a task again if its result is beyond the limit of bytes", `${graph}/machine.rs`, "if self.reused_bytes >= self.context.follow_up_bytes {", "if false {"],
  ["forget a task whose result is beyond the limit of bytes", `${graph}/machine.rs`, "// The timer continues here as well.\n                break;", "self.work.task_mut(*no).wake_at = None;\n                continue;"],
  ["keep result_hash after a rerun", `${graph}/amend.rs`, "if forget {", "if false && forget {"],
  ["keep the old digest with a result from before", `${graph}/amend.rs`, "(task.result_hash, task.result_digest) = (result_hash, result_digest);", "task.result_hash = result_hash;"],
  ["accept a result of an older generation", `${graph}/attempt.rs`, "let same_generation = attempt.generation == task.generation;", "let same_generation = true;"],
  ["extend a lease beyond the deadline", `${graph}/attempt.rs`, "row.lease_until = end.min(now + lease(row.limit()));", "row.lease_until = end.max(now + lease(row.limit()));"],
  ["let the timer of a running task come after its lease", `${graph}/attempt.rs`, "self.work.task_mut(no).wake_at = Some(lease);", "self.work.task_mut(no).wake_at = Some(lease + 60_000);"],
  ["resolve all tasks in one transaction", `${graph}/machine.rs`, "            self.resolve.clear();\n", ""],
  ["resolve a task before its dependency is stored", `${graph}/work.rs`, "let is_blocked = cell.row.state == TaskState::Blocked;", "let is_blocked = true;"],
  ["count generations from 1 for each task", `${graph}/amend.rs`, "task.generation = revision;", "let _ = revision; task.generation += 1;"],
  ["accept a grant of any age", `${graph}/attempt.rs`, "if active && in_time {", "if active || in_time {"],
  ["forget the dependents of a task that fails", `${graph}/attempt.rs`, "if is_success && let Some(task) = self.work.task_no(&caller.task) {", "if let Some(task) = self.work.task_no(&caller.task) {"],
  ["send a report without a timer", `${graph}/machine.rs`, "self.work.link_mut(pool).wake_at = Some(now + REPORT_REPEAT);", "let _ = (pool, now + REPORT_REPEAT);"],
  ["ignore the incarnation in the pool", pool, "Some(known) if known.incarnation > sender => return,", ""],
  ["forget that a graph waits after a retry", `${graph}/machine.rs`, "row.ready_at.get_or_insert(now);\n        let pool = row.pool_id.clone();\n        self.touch_now(&pool);", "row.ready_at.get_or_insert(now);"],
  ["count an attempt that nobody started", `${graph}/attempt.rs`, "self.work.delete_attempt(no, number);\n            self.become_ready(no);", "self.work.delete_attempt(no, number);\n            self.work.task_mut(no).tries += 1;\n            self.become_ready(no);"],
  ["keep attempts that nobody started", `${graph}/attempt.rs`, "self.work.delete_attempt(no, number);", "self.work.attempt_mut(no, number).state = AttemptState::Lost;"],
  ["bring back an older checkpoint", `${graph}/attempt.rs`, "save.filter(|save| save.number > last)", "save.filter(|save| save.number > last || true)"],
  ["use the checkpoint of an earlier generation", `${graph}/work.rs`, "(*generation == task.generation).then_some(", "(*generation == task.generation || true).then_some("],
  ["give the slot of a waiting task back", `${graph}/attempt.rs`, "self.work.slot_mut(&pool, slot).attempt = Some(next);", "self.work.slot_mut(&pool, slot).attempt = Some(next); self.release(&pool, slot, Outcome::Interrupted);"],
  ["count every look at a job outside as an attempt", `${graph}/attempt.rs`, "if is_first {", "if is_first || true {"],
  ["forget news that come before the wait", `${graph}/attempt.rs`, "let at = if is_woken {", "let at = if is_woken && false {"],
  ["start the time of a job outside again", `${graph}/attempt.rs`, "*row.deadline.get_or_insert(now + limit);", "*row.deadline.insert(now + limit);"],
  ["give a job outside up when no executor looks after it", `${graph}/attempt.rs`, "lease_until: deadline,", "lease_until: deadline.min(at + START_WINDOW),"],
  ["look after a job only when its time is over", `${graph}/attempt.rs`, "let end = if now < last { last } else { deadline };", "let end = deadline.max(last);"],
  ["give up attempts whose lease ended while the engine was away", `${graph}/attempt.rs`, "if was_away && !is_over {", "if false && was_away && !is_over {"],
  ["count a time that ended while the engine was away as a try", `${graph}/attempt.rs`, "let (class, message) = if was_away {", "let (class, message) = if false {"],
  ["ignore the delay of a task", `${graph}/machine.rs`, "let Some(delay) = row.delay_ms else {", "let Some(delay) = row.delay_ms.filter(|_| false) else {"],
  ["start the delay of a task again when it changes", `${graph}/amend.rs`, "let wake_at = task.wake_at.map(|at| at + difference);", "let wake_at = task.wake_at.map(|_| self.now() + spec.delay_ms.unwrap_or(0) + 0 * difference);"],
  ["ignore max_attempts", `${graph}/attempt.rs`, "if is_final || attempts >= task.max_attempts {", "if is_final {"],
  ["count an interruption as a try", `${graph}/attempt.rs`, "task.tries += u32::from(class.is_try());", "task.tries += u32::from(class.is_try() || class == Outcome::Interrupted);"],
  ["handle a due task without its attempt", `${graph}/machine.rs`, "&& has_attempt(task))", "&& (true || has_attempt(task)))"],
  ["cancel a graph after its last task has finished", `${graph}/machine.rs`, "if must_settle {", "if must_settle && false {"],
  ["keep released slots during a recovery", `${graph}/work.rs`, "self.first.push(Change::DeleteAllSlots);", ""],
  ["keep the graphs of a pool during a recovery", pool, "let recovers = self.events.contains(&Event::Recover);", "let recovers = false;"],
  ["grant more than the limit", pool, "let free = row.working.saturating_sub(used);", "let free = (row.working + 1).saturating_sub(used);"],
  ["ignore the limit of an owner", pool, "if has_more && *slots < limit {", "if has_more {"],
  ["let an owner at its limit block the others", pool, ".filter(|owner| by_owner.get(*owner).is_none_or(|slots| *slots < limit))\n                .map(|owner| (self.rows.turns[owner], owner.clone()))", ".map(|owner| (self.rows.turns[owner], owner.clone()))\n                .take_while(|(_, owner)| by_owner.get(owner).is_none_or(|slots| *slots < limit))"],
  ["serve the newest graph of an owner first", pool, "Reverse(self.rows.graphs[graph].incarnation)", "Reverse(-self.rows.graphs[graph].incarnation)"],
  ["add trials before the wait is over", pool, "let has_waited = row.state_until.is_none_or(|at| at <= now);", "let has_waited = true;"],
  ["ignore the trials after the pool has opened", pool, "row.state = PoolState::Open;\n        row.state_until = None;", "row.state = PoolState::Open;\n        row.epoch_slot = row.next_slot;\n        row.state_until = None;"],
  ["offer more slots to a graph that does not answer", pool, "&& !silent.contains(graph)", ""],
  ["count an offer without an answer as a trial", pool, "trials.filter(|slot| !is_unanswered(slot, now));", "trials.filter(|_| now > 0);"],
  ["keep all reserved slots of a throttled pool", pool, "let reserved = reserved * working / capacity;", "let _ = (working, capacity);"],
  ["grant more slots than the rate", pool, "Some(rate.slots.saturating_sub(granted))", "Some(rate.slots.saturating_sub(granted / 2))"],
  ["forget the slots of a rate too early", pool, "began_at + self.part() + self.per_ms", "began_at + self.per_ms"],
  ["forget the slots of a rate when its period gets shorter", pool, "if new.part() >= old.part() {", "if new.part() >= old.part() || true {"],
  ["hold tasks back without a timer", pool, "row.rate_until = next.filter(|_| is_held_back);", "row.rate_until = next.filter(|_| is_held_back && false);"],
  ["let every new owner go first", pool, "let turn = row.next_turn;\n                row.next_turn += 1;\n                self.rows.turns.insert(owner, turn);", "let turn = -row.next_turn;\n                row.next_turn += 1;\n                self.rows.turns.insert(owner, turn);"],
];

const root = join(import.meta.dirname, "..");
const outdated = errors.filter(([, file, before]) => readFileSync(join(root, file), "utf8").split(before).length !== 2);
if (outdated.length > 0) {
  for (const [name, file] of outdated) {
    console.log(`OUTDATED  ${name}: the text to replace does not occur exactly once in ${file}`);
  }
  process.exit(1);
}
const [part, parts] = (process.argv[2] ?? "1/1").split("/").map(Number);
if (!(part >= 1 && part <= parts)) throw new Error("the argument has to be like 2/3");
const chosen = errors.filter((_, index) => index % parts === part - 1);
const copy = mkdtempSync(join(tmpdir(), "stepwell-mutations-"));
const target = process.env.CARGO_TARGET_DIR ?? join(root, "target", "mutations");
const run = (args) =>
  spawnSync("cargo", args, { cwd: copy, env: { ...process.env, CARGO_TARGET_DIR: target }, encoding: "utf8" });
let missed = 0;
try {
  for (const part of ["crates", "examples", "Cargo.toml", "Cargo.lock", "rust-toolchain.toml"]) {
    if (existsSync(join(root, part))) cpSync(join(root, part), join(copy, part), { recursive: true });
  }
  const unchanged = run(["run", "--release", "--quiet", "-p", "stepwell-sim", "--", "--runs", "20000"]);
  if (unchanged.status !== 0) {
    console.log(`the simulator fails without any deliberate error:\n${unchanged.stderr}${unchanged.stdout}`);
    process.exitCode = 1;
    chosen.length = 0;
  }
  for (const [name, file, before, after] of chosen) {
    const path = join(copy, file);
    const original = readFileSync(path, "utf8");
    writeFileSync(path, original.replace(before, () => after));
    const build = run(["build", "--release", "--quiet", "-p", "stepwell-sim"]);
    if (build.status !== 0) {
      console.log(`INVALID   ${name}:\n${build.stderr}`);
      missed += 1;
    } else {
      const simulation = run(["run", "--release", "--quiet", "-p", "stepwell-sim", "--", "--runs", "20000"]);
      const found = simulation.status !== 0 ? "simulation" : run(["test", "--quiet", "-p", "stepwell-core"]).status !== 0 ? "unit test" : null;
      console.log(`${found ? "found" : "MISSED"}     ${name}${found ? ` (${found})` : ""}`);
      missed += found ? 0 : 1;
    }
    writeFileSync(path, original);
  }
} finally {
  rmSync(copy, { recursive: true, force: true });
}
if (missed > 0) process.exitCode = 1;
