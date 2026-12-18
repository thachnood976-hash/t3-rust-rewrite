// Differential check of app/src/dispatch.rs: thread flag commands run through the original
// Orchestrator.dispatch (the replay harness over a database file) and through Rust on a copy of the
// database the original had built. Rust replays the original's clock and event ids, taken from its
// receipts and events; answers, events, receipts, projections and the marker must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-dispatch.mjs
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run, modelSelection } from "../../apps/server/src/orchestration-v2/dispatchOracle.ts";
import { run as commit } from "../../apps/server/src/orchestration-v2/commitCommandOracle.ts";
import { run as projectCommit } from "../../apps/server/src/orchestration-v2/projectCommitOracle.ts";
import { CodexProviderCapabilitiesV2 } from "../../apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.ts";

const dir = mkdtempSync(join(tmpdir(), "t3-dispatch-"));
const [dbA, dbB] = [join(dir, "orig.sqlite"), join(dir, "rust.sqlite")];
let n = 0;
const cmd = (type, threadId, extra = {}) => ({ type, commandId: `c${++n}`, threadId, ...extra });
const create = (threadId) => cmd("thread.create", threadId, { projectId: "project-1", title: threadId, modelSelection, runtimeMode: "full-access", interactionMode: "default", branch: null, worktreePath: null, createdBy: "user", creationSource: "web" });

// Setup, original only: threads in the states the checks need.
const threads = ["t-plain", "t-pinned", "t-settled", "t-archived", "t-deleted", "t-tagged", "t-settled-2", "t-busy", "t-queued", "t-cohort", "t-prep", "t-link", "t-queue2", "t-ask", "t-block", "t-typed", "t-wake", "t-tool", "t-cohort2", "t-bg", "t-bg-sub", "t-bg-aw", "t-bg-free", "t-bg-rb", "t-bg-tool", "t-att", "t-cohort3", "t-acp", "t-req", "t-msg", "t-pr", "t-legacy", "t-pw", "t-stop", "t-stop-cancelled", "t-stop-old", "t-ls"];
const setup = [
  ...threads.map(create),
  ...["t-dismiss", "t-dismiss-child", "t-dismiss-native"].map(create),
  // Workspace moves: threads with a branch to clear, one already in a worktree, and ones made unmovable below.
  ...["t-mv", "t-mv-same", "t-mv-sub", "t-mv-pending", "t-mv-failed", "t-mv-departing", "t-mv-departed", "t-mv-cp", "t-mv-live"].map(create),
  { ...create("t-mv-wt"), worktreePath: dir },
  // Pull request discovery: threads in a real project (project-1 is not one), one of them settled.
  { ...create("t-disc"), projectId: "p-dest" }, { ...create("t-disc-settled"), projectId: "p-dest" }, cmd("thread.settle", "t-disc-settled"), { ...create("t-disc-archived"), projectId: "p-dest" }, cmd("thread.archive", "t-disc-archived"),
  ...["t-mv", "t-mv-same", "t-mv-wt"].map((t) => cmd("thread.metadata.update", t, { branch: "feat/mv" })),
  // Folder adoption: a worktree in the destination's folder, another folder, an archived project's folder, and none.
  { ...create("t-ad"), worktreePath: join(dir, "adopt") }, { ...create("t-ad-mis"), worktreePath: join(dir, "elsewhere") },
  { ...create("t-ad-wt"), worktreePath: join(dir, "arch") }, { ...create("t-ad-gone"), worktreePath: join(dir, "gone") }, create("t-ad-null"),
  cmd("thread.metadata.update", "t-ad", { branch: "feat/ad" }),
  cmd("thread.pin", "t-pinned", { orderKey: "a0" }),
  cmd("thread.settle", "t-settled"), cmd("thread.settle", "t-settled-2"),
  cmd("thread.archive", "t-archived"),
  cmd("thread.delete", "t-deleted"),
  cmd("thread.tag.set", "t-tagged", { tag: "bug", tagged: true }),
  cmd("thread.metadata.update", "t-legacy", { linkedPullRequest: { projectId: "project-1", repository: "o/legacy", number: 3, url: "https://github.com/o/legacy/pull/3" } }),
  // Moved-here threads: one not yet adopted, one adopted, one with no origin, one deleted, one archived.
  { ...create("t-lo"), linkOrigin: { sessionId: "s-lo", label: "laptop" } },
  { ...create("t-lo-full"), linkOrigin: { sessionId: "s-lo", label: "laptop", access: "full-access", adopted: true } },
  { ...create("t-lo-arch"), linkOrigin: { sessionId: "s-arch", label: "desk" } }, cmd("thread.archive", "t-lo-arch"),
  { ...create("t-lo-del"), linkOrigin: { sessionId: "s-del", label: "phone" } }, cmd("thread.delete", "t-lo-del"),
];
// Side chats of t-parent: one live, one archived before the parent, one deleted, one with a running
// delegated task.
const fork = (source, target, sideChat) => ({ type: "thread.fork", commandId: `c${++n}`, sourceThreadId: source, targetThreadId: target, sourcePoint: { type: "latest_stable" }, ...(sideChat ? { sideChat: true } : {}), createdBy: "user", creationSource: "web" });
setup.push(create("t-parent"), fork("t-parent", "sc-1", true), fork("t-parent", "sc-2", true), fork("t-parent", "sc-3", true), fork("t-parent", "sc-busy", true),
  cmd("thread.archive", "sc-2"), cmd("thread.delete", "sc-3"));
const setupResults = await run(dbA, setup);
const failed = setupResults.filter((r) => r.err);
if (failed.length) console.log("setup refusals:", JSON.stringify(failed));
// Runs for mark-unread, committed through the real EventSink: completed runs, and on t-pinned a later
// run still going, so the shell's presented run has no completion time.
const runEvent = (threadId, id, ordinal, completedAt) => ({
  id: `ev-${id}`, type: "run.created", threadId, occurredAt: "2026-02-01T00:00:00.000Z",
  payload: { id, threadId, ordinal, providerInstanceId: modelSelection.instanceId, modelSelection, providerThreadId: null, userMessageId: `msg-${id}`, rootNodeId: null, activeAttemptId: null,
    status: completedAt ? "completed" : "running", requestedAt: "2026-02-01T00:00:00.000Z", startedAt: "2026-02-01T00:00:01.000Z", completedAt, checkpointId: null, contextHandoffId: null },
});
const runs = [["t-plain", "run-p1", 1, "2026-02-01T00:05:00.123Z"], ["t-settled", "run-s1", 1, "2026-02-01T00:06:00.000Z"], ["t-pinned", "run-k1", 1, "2026-02-01T00:07:00.000Z"], ["t-pinned", "run-k2", 2, null], ["t-tagged", "run-g1", 1, "2026-02-01T00:08:00.001Z"], ["t-queued", "run-q1", 1, "queued"], ["t-queue2", "run-q2", 1, "queued"], ["t-busy", "run-b1", 1, "2026-02-01T00:09:00.000Z"], ["t-cohort", "run-c1", 1, "2026-02-01T00:09:00.000Z"]];
const T = "2026-02-01T00:00:00.000Z";
const seed = runs.map(([t, id, o, at]) => {
  const e = runEvent(t, id, o, at === "queued" ? null : at);
  if (at === "queued") Object.assign(e.payload, { status: "queued", startedAt: null });
  return { commandId: `seed-${id}`, threadId: t, commandType: "run.start", acceptedAt: T, events: [e], effects: [], now: T };
});
// Provider sessions for archive and settle to detach: live, stopped and failed ones, one shared by two threads.
const session = (threadId, id, status, updatedAt, type = "provider-session.attached") => ({
  id: `ev-${id}-${threadId}`, type, threadId, driver: "codex", providerInstanceId: modelSelection.instanceId, occurredAt: T,
  payload: { id, driver: "codex", providerInstanceId: modelSelection.instanceId, status, cwd: "/work", model: null, capabilities: CodexProviderCapabilitiesV2, createdAt: T, updatedAt, lastError: null },
});
const sessions = [["t-plain", "ps-1", "ready", "2026-02-01T00:02:00.000Z"], ["t-plain", "ps-2", "stopped", "2026-02-01T00:01:00.000Z"], ["t-plain", "ps-0", "running", "2026-02-01T00:02:30.000Z"], ["t-tagged", "ps-3", "error", T], ["t-tagged", "ps-4", "waiting", T], ["t-settled", "ps-5", "starting", T], ["t-pinned", "ps-5", "starting", T], ["t-busy", "ps-6", "ready", T], ["sc-1", "ps-7", "ready", T], ["t-parent", "ps-8", "ready", T], ["t-mv-live", "ps-mv", "ready", T]];
// A session that cannot switch runtime mode in place: runtime mode and tool changes detach it (left to the original).
const acp = session("t-acp", "ps-acp", "ready", T);
acp.payload.capabilities = { ...CodexProviderCapabilitiesV2, sessions: { ...CodexProviderCapabilitiesV2.sessions, supportsRuntimeModeSwitchInSession: false } };
seed.push({ commandId: "seed-ps-acp", threadId: "t-acp", commandType: "provider-session.attach", acceptedAt: T, events: [acp], effects: [], now: T });
for (const [t, id, status, at] of sessions) seed.push({ commandId: `seed-${id}-${t}`, threadId: t, commandType: "provider-session.attach", acceptedAt: T, events: [session(t, id, status, at)], effects: [], now: T });
// App-owned delegated tasks: one still running (archive refuses), one finished (its cohort is not ported).
const subagent = (threadId, id, runId, status) => ({
  id: `ev-${id}`, type: "subagent.updated", threadId, occurredAt: T,
  payload: { id, threadId, runId, parentNodeId: `node-${id}`, origin: "app_owned", createdBy: "agent", driver: "codex", providerInstanceId: modelSelection.instanceId, providerThreadId: null, childThreadId: `child-${id}`, nativeTaskRef: null, prompt: "p", title: null, model: null, status, result: null, startedAt: T, completedAt: null, updatedAt: T },
});
seed.push({ commandId: "seed-sa-1", threadId: "t-busy", commandType: "run.start", acceptedAt: T, events: [subagent("t-busy", "sa-1", "run-b1", "running")], effects: [], now: T });
seed.push({ commandId: "seed-sa-3", threadId: "sc-busy", commandType: "run.start", acceptedAt: T, events: [subagent("sc-busy", "sa-3", null, "running")], effects: [], now: T });
seed.push({ commandId: "seed-sa-2", threadId: "t-cohort", commandType: "run.start", acceptedAt: T, events: [subagent("t-cohort", "sa-2", "run-c1", "completed")], effects: [], now: T });
// Archive's cancellations: a preparing run with an open attempt, open and settled nodes, its running
// workspace preparation item and another command; link requests closed by archive and settle.
const node = (id, kind, status, startedAt) => ({ id: `ev-${id}`, type: "node.updated", threadId: "t-prep", runId: "run-r1", occurredAt: T,
  payload: { id, threadId: "t-prep", runId: "run-r1", parentNodeId: kind === "root_turn" ? null : "node-r1", rootNodeId: "node-r1", kind, status, countsForRun: true, providerThreadId: null, providerTurnId: null, nativeItemRef: null, runtimeRequestId: null, checkpointScopeId: null, startedAt, completedAt: null } });
const item = (threadId, id, runId, ordinal, extra) => ({ id: `ev-${id}`, type: "turn-item.updated", threadId, ...(runId ? { runId } : {}), occurredAt: T,
  payload: { id, threadId, runId, nodeId: null, providerThreadId: null, providerTurnId: null, nativeItemRef: null, parentItemId: null, ordinal, title: null, startedAt: T, completedAt: null, updatedAt: T, ...extra } });
const link = (status, linkStatus) => ({ type: "link_request", status, linkStatus, reason: "Run it there." });
const prepRun = runEvent("t-prep", "run-r1", 1, null);
Object.assign(prepRun.payload, { status: "preparing", startedAt: null, rootNodeId: "node-r1", activeAttemptId: "att-r1" });
seed.push({ commandId: "seed-prep", threadId: "t-prep", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  prepRun,
  { id: "ev-att-r1", type: "run-attempt.created", threadId: "t-prep", runId: "run-r1", occurredAt: T, payload: { id: "att-r1", runId: "run-r1", attemptOrdinal: 1, rootNodeId: "node-r1", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-r1", providerTurnId: null, reason: "initial", status: "pending", startedAt: null, completedAt: null } },
  { id: "ev-att-r2", type: "run-attempt.created", threadId: "t-prep", runId: "run-r1", occurredAt: T, payload: { id: "att-r2", runId: "run-r1", attemptOrdinal: 2, rootNodeId: "node-r1", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-r1", providerTurnId: null, reason: "retry", status: "completed", startedAt: T, completedAt: T } },
  node("node-r2", "tool_call", "pending", null), node("node-r1", "root_turn", "running", T), node("node-r3", "reasoning", "completed", T), node("node-r0", "plan", "waiting", "2026-01-01T00:00:00.000Z"),
  item("t-prep", "item-r2", "run-r1", 2, { type: "command_execution", status: "running", input: "npm test" }),
  { ...item("t-prep", "item-r1", "run-r1", 1, { type: "command_execution", status: "running", input: "Preparing workspace" }), payload: { ...item("t-prep", "item-r1", "run-r1", 1, {}).payload, nodeId: "node-r1", type: "command_execution", status: "running", input: "Preparing workspace" } },
  item("t-prep", "item-r3", "run-r1", 3, link("waiting", "pending")),
] });
seed.push({ commandId: "seed-link", threadId: "t-link", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  item("t-link", "item-l2", null, 2, link("waiting", "pending")), item("t-link", "item-l1", null, 1, link("waiting", "pending")),
  item("t-link", "item-l3", null, 3, link("waiting", "linked")), item("t-link", "item-l4", null, 4, link("completed", "pending")),
] });
// Settle's cascade: questions answered by message are cancelled (one with its node and card, one
// whose node is gone), automatic queued runs are cancelled (an agent's, with a root node and attempt,
// and a scheduled one without); a live approval or a typed queued message refuses; a delegated wake
// stays with the original.
const T2 = "2026-02-01T00:03:00.000Z";
const ask = (threadId, id, nodeId, capability, createdAt) => ({ id: `ev-${id}`, type: "runtime-request.updated", threadId, occurredAt: T,
  payload: { id, nodeId, providerTurnId: null, nativeRequestRef: null, kind: "user_input", status: "pending", responseCapability: capability, createdAt, resolvedAt: null } });
const plainNode = (threadId, id, runId, kind, status) => ({ id: `ev-${id}`, type: "node.updated", threadId, ...(runId ? { runId } : {}), occurredAt: T,
  payload: { id, threadId, runId, parentNodeId: null, rootNodeId: id, kind, status, countsForRun: true, providerThreadId: null, providerTurnId: null, nativeItemRef: null, runtimeRequestId: null, checkpointScopeId: null, startedAt: T, completedAt: null } });
const message = (threadId, id, runId, extra) => ({ id: `ev-${id}`, type: "message.updated", threadId, runId, occurredAt: T,
  payload: { id, threadId, runId, nodeId: null, role: "user", text: "next", attachments: [], streaming: false, createdBy: "user", creationSource: "server", createdAt: T, updatedAt: T, ...extra } });
const queuedRun = (threadId, id, ordinal, extra = {}) => { const e = runEvent(threadId, id, ordinal, null); Object.assign(e.payload, { status: "queued", startedAt: null, ...extra }); return e; };
seed.push({ commandId: "seed-ask", threadId: "t-ask", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  runEvent("t-ask", "run-a1", 1, "2026-02-01T00:02:00.000Z"),
  plainNode("t-ask", "node-a1", "run-a1", "user_input_request", "waiting"),
  ask("t-ask", "rq-a1", "node-a1", { type: "message" }, T), ask("t-ask", "rq-a0", "node-gone", { type: "message" }, T2),
  { ...item("t-ask", "item-a1", "run-a1", 5, {}), payload: { ...item("t-ask", "item-a1", "run-a1", 5, {}).payload, nodeId: "node-a1", type: "user_input_request", status: "waiting", requestId: "rq-a1", questions: [], responseMode: "message" } },
  queuedRun("t-ask", "run-a2", 2, { rootNodeId: "node-a2", activeAttemptId: "att-a2" }),
  plainNode("t-ask", "node-a2", "run-a2", "root_turn", "pending"),
  { id: "ev-att-a2", type: "run-attempt.created", threadId: "t-ask", runId: "run-a2", occurredAt: T, payload: { id: "att-a2", runId: "run-a2", attemptOrdinal: 1, rootNodeId: "node-a2", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-a2", providerTurnId: null, reason: "initial", status: "pending", startedAt: null, completedAt: null } },
  message("t-ask", "msg-run-a2", "run-a2", { createdBy: "agent" }),
  queuedRun("t-ask", "run-a3", 3), message("t-ask", "msg-run-a3", "run-a3", { scheduledTaskId: "task-1" }),
] });
// A pending request on a finished run: changed tools wait for it.
seed.push({ commandId: "seed-req", threadId: "t-req", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [runEvent("t-req", "run-tr", 1, T), ask("t-req", "rq-tr", "node-tr", { type: "message" }, T)] });
seed.push({ commandId: "seed-block", threadId: "t-block", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  plainNode("t-block", "node-b1", null, "user_input_request", "waiting"), ask("t-block", "rq-b1", "node-b1", { type: "live", providerSessionId: "ps-6" }, T),
  queuedRun("t-block", "run-b9", 1), message("t-block", "msg-run-b9", "run-b9", {}),
] });
seed.push({ commandId: "seed-tool", threadId: "t-tool", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  { ...ask("t-tool", "rq-t1", "node-t1", { type: "message" }, T), payload: { ...ask("t-tool", "rq-t1", "node-t1", { type: "message" }, T).payload, kind: "dynamic_tool_call" } },
] });
seed.push({ commandId: "seed-typed", threadId: "t-typed", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  queuedRun("t-typed", "run-t1", 1), message("t-typed", "msg-run-t1", "run-t1", { createdBy: "agent" }),
  queuedRun("t-typed", "run-t2", 2), message("t-typed", "msg-run-t2", "run-t2", {}),
] });
// Cohorts: archive disposes each (runs with one, then runs of unsettled app-owned tasks), a settle
// wake disposes its parent run's.
const cohortRun = (threadId, id, ordinal, status, delegatedCompletion) => { const e = runEvent(threadId, id, ordinal, status === "completed" ? T : null); Object.assign(e.payload, { status, ...(status === "queued" ? { startedAt: null } : {}), ...(delegatedCompletion ? { delegatedCompletion } : {}) }); return e; };
const task = (threadId, id, runId, startedAt, extra) => { const e = subagent(threadId, id, runId, "completed"); Object.assign(e.payload, { childThreadId: null, startedAt, ...extra }); return e; };
seed.push({ commandId: "seed-wake", threadId: "t-wake", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  cohortRun("t-wake", "run-w0", 1, "completed", { disposition: "open", nextGeneration: 2, delivery: { generation: 1, messageId: "msg-run-w1", taskIds: ["sa-w0"] } }),
  task("t-wake", "sa-w0", "run-w0", T, { completionDelivery: { state: "claimed", observedByRunId: null } }), task("t-wake", "sa-w9", "run-w0", T, { completionDelivery: { state: "delivered", observedByRunId: "run-w0" } }),
  queuedRun("t-wake", "run-w1", 2), message("t-wake", "msg-run-w1", "run-w1", { createdBy: "system", delegatedCompletion: { parentRunId: "run-w0", generation: 1, taskIds: ["sa-w0"] } }),
] });
seed.push({ commandId: "seed-cohort2", threadId: "t-cohort2", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  cohortRun("t-cohort2", "run-d1", 1, "completed", { disposition: "open", reopenedAfterStop: true, nextGeneration: 3, delivery: { generation: 2, messageId: "msg-x", taskIds: [] } }),
  cohortRun("t-cohort2", "run-d2", 2, "queued", { disposition: "stopped", nextGeneration: 1, delivery: null }),
  cohortRun("t-cohort2", "run-d3", 3, "completed", null),
  task("t-cohort2", "sa-d1a", "run-d1", "2026-01-03T00:00:00.000Z", { completionDelivery: { state: "pending", observedByRunId: null } }),
  task("t-cohort2", "sa-d1b", "run-d1", "2026-01-02T00:00:00.000Z", { completionDelivery: { state: "acknowledged", observedByRunId: "run-d1" } }),
  task("t-cohort2", "sa-d1c", "run-d1", "2026-01-04T00:00:00.000Z", {}),
  task("t-cohort2", "sa-d3a", "run-d3", "2026-01-01T00:00:00.000Z", { completionDelivery: { state: "claimed", observedByRunId: null } }),
  task("t-cohort2", "sa-d3b", "run-d3", "2026-01-01T00:00:00.000Z", { completionDelivery: { state: "delivered", observedByRunId: "run-d3" } }),
  // A run whose only task is settled is not read; a still-running task already disposed is read but left alone.
  cohortRun("t-cohort2", "run-d4", 4, "completed", null),
  task("t-cohort2", "sa-d4", "run-d4", "2026-01-05T00:00:00.000Z", { completionDelivery: { state: "delivered", observedByRunId: "run-d4" } }),
  { ...task("t-cohort2", "sa-d1d", "run-d1", "2026-01-06T00:00:00.000Z", { completionDelivery: { state: "disposed", observedByRunId: null } }), payload: { ...task("t-cohort2", "sa-d1d", "run-d1", "2026-01-06T00:00:00.000Z", { completionDelivery: { state: "disposed", observedByRunId: null } }).payload, status: "running" } },
] });
// Settle's background-work rule: subagents, other tools and awaited work hold; plain commands,
// app-owned tasks, persistent tools, rolled-back runs' items and a thread without runs do not.
const subagentItem = (threadId, id, runId, ordinal, origin) => item(threadId, id, runId, ordinal, { type: "subagent", status: "running", subagentId: `node-${id}`, origin, driver: "codex", providerInstanceId: modelSelection.instanceId, childThreadId: null, prompt: "p", result: null });
const providerThread = (threadId, id, tasks) => ({ id: `ev-${id}`, type: "provider-thread.updated", threadId, driver: "codex", providerInstanceId: modelSelection.instanceId, occurredAt: T,
  payload: { id, driver: "codex", providerInstanceId: modelSelection.instanceId, providerSessionId: null, appThreadId: threadId, ownerNodeId: null, nativeThreadRef: null, nativeConversationHeadRef: null, status: "idle", firstRunOrdinal: 1, lastRunOrdinal: 1, handoffIds: [], forkedFrom: null, pendingBackgroundTasks: tasks, createdAt: T, updatedAt: T } });
const bg = (threadId, events) => seed.push({ commandId: `seed-${threadId}`, threadId, commandType: "run.start", acceptedAt: T, now: T, effects: [], events });
bg("t-bg", [item("t-bg", "item-bg", null, 1, { type: "command_execution", status: "running", input: "npm run dev" }), subagentItem("t-bg", "item-bg2", null, 2, "provider_native")]);
// Stop requests: the latest executed run's counts, a cancelled request and an older run's do not.
const stopItem = (t, id, runId, ordinal, status) => item(t, id, runId, ordinal, { type: "run_interrupt_request", status, message: "Stop", completedAt: status === "cancelled" ? null : T });
bg("t-stop", [runEvent("t-stop", "run-st1", 1, T), stopItem("t-stop", "item-st1", "run-st1", 1, "completed")]);
bg("t-stop-cancelled", [runEvent("t-stop-cancelled", "run-sc1", 1, T), stopItem("t-stop-cancelled", "item-sc1", "run-sc1", 1, "cancelled")]);
bg("t-stop-old", [runEvent("t-stop-old", "run-so1", 1, T), stopItem("t-stop-old", "item-so1", "run-so1", 1, "completed"), runEvent("t-stop-old", "run-so2", 2, null)]);
bg("t-bg-sub", [runEvent("t-bg-sub", "run-bs", 1, T), subagentItem("t-bg-sub", "item-bs", "run-bs", 1, "provider_native")]);
bg("t-bg-tool", [runEvent("t-bg-tool", "run-bt", 1, T), item("t-bg-tool", "item-bt", "run-bt", 1, { type: "dynamic_tool", status: "running", toolName: "build", input: {} })]);
bg("t-bg-aw", [runEvent("t-bg-aw", "run-ba", 1, T), providerThread("t-bg-aw", "pt-ba", [{ taskId: "task-free", kind: "command" }, { taskId: "task-aw", kind: "command", awaited: true }])]);
bg("t-bg-free", [runEvent("t-bg-free", "run-bf", 1, T), providerThread("t-bg-free", "pt-bf", [{ taskId: "task-dev", kind: "monitor" }]),
  item("t-bg-free", "item-bf1", "run-bf", 1, { type: "command_execution", status: "running", input: "npm run dev" }),
  subagentItem("t-bg-free", "item-bf2", "run-bf", 2, "app_owned"),
  item("t-bg-free", "item-bf3", "run-bf", 3, { type: "dynamic_tool", status: "running", toolName: "watch", input: { persistent: true } })]);
// Deleted while running: the cohort closes on the cancelled run; a pending turn start is cancelled
// with the deletion, a terminal cleanup is not.
seed.push({ commandId: "seed-t-cohort3", threadId: "t-cohort3", commandType: "run.start", acceptedAt: T, now: T, events: [cohortRun("t-cohort3", "run-e1", 1, "running", { disposition: "open", nextGeneration: 2, delivery: null })],
  effects: [{ id: "fx-turn", commandId: "seed-t-cohort3", threadId: "t-cohort3", request: { type: "provider-turn.start", runId: "run-e1" } }, { id: "fx-term", commandId: "seed-t-cohort3", threadId: "t-cohort3", request: { type: "terminal.cleanup" } }] });
// A message attachment: deletion's attachment cleanup stays with the original.
bg("t-att", [runEvent("t-att", "run-at", 1, T), message("t-att", "msg-run-at", "run-at", { attachments: [{ type: "image", id: "att-1", name: "a.png", mimeType: "image/png", sizeBytes: 10 }] })]);
// Stored open stats: an old open (its score decays), one with a key the schema drops, one it cannot read.
const visited = (t, opens) => seed.push({ commandId: `seed-visit-${t}`, threadId: t, commandType: "thread.visit", acceptedAt: T, now: T, effects: [],
  events: [{ id: `ev-visit-${t}`, type: "thread.visit-recorded", threadId: t, providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { lastVisitedAt: "2026-02-01T00:00:00.000Z", opens } }] });
visited("t-settled", { openedAt: Date.parse(T), scoredAt: Date.parse(T) - 5000, score: 3.25, picks: [{ query: "old pick", at: Date.parse(T) }, { query: "fix bug", at: Date.parse(T) }] });
visited("t-pinned", { openedAt: Date.parse(T), score: 1, picks: [], extra: true });
visited("t-tagged", { openedAt: Date.parse(T), score: -1, picks: [] });
// A message with no run of its own: the thread is no longer empty.
bg("t-msg", [message("t-msg", "msg-only", "run-none", {})]);
const rolledBack = runEvent("t-bg-rb", "run-br1", 1, T);
rolledBack.payload.status = "rolled_back";
bg("t-bg-rb", [rolledBack, subagentItem("t-bg-rb", "item-br", "run-br1", 1, "provider_native"), runEvent("t-bg-rb", "run-br2", 2, T)]);
// Pull request links commands cannot make: spellings of one key (folded on unlink, a watch kept),
// stack members and layers (unlink leaves a tombstone), a tombstone to link again.
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const stored = JSON.parse(db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = 't-pr'").get().payload_json);
  db.close();
  const W = (head) => ({ startedAt: T, headSha: head, failedChecks: [], passed: false, passedChecks: [], remarksThrough: T, remarkIds: [], conflicting: false, wakes: 0 });
  const pr = (host, repository, number, source, extra = {}) => ({ host, repository, number, url: `https://github.com/${repository.toLowerCase()}/pull/${number}`, source, linkedAt: T, snapshot: null, stack: null, ...extra });
  const layers = { kind: "native", id: "stack-1", number: 3, url: "https://github.com/owner/c/pull/3", base: "main", layers: [{ number: 3, headBranch: "c1", state: "open" }, { number: 4, headBranch: "c2", state: "open" }] };
  const pullRequests = [
    pr("github.com", "owner/x", 1, "stack-dismissed", { endedWatch: W("e1") }), pr("GitHub.com", "Owner/X", 1, "manual", { endedWatch: W("e2") }), pr("github.com", "OWNER/x", 1, "stack-dismissed", { watch: W("w") }),
    pr("github.com", "owner/b", 2, "stack"), pr("github.com", "owner/c", 3, "manual", { stack: layers }), pr("github.com", "owner/c", 4, "manual", { watch: W("w4") }),
    pr("github.com", "owner/e", 5, "agent", { watch: W("w5"), repositoryWebUrl: "https://github.com/owner/e" }), pr("github.com", "owner/f", 6, "stack-dismissed", { url: "https://github.com/owner/f/pull/6?from=stack" }),
    pr("github.com", "owner/s", 8, "manual", { stack: { ...layers, id: "stack-2", number: 20, layers: [{ number: 20, headBranch: "s1", state: "open" }] } }), pr("github.com", "owner/y", 7, "manual"), pr("github.com", "owner/y", 7, "created"),
  ];
  seed.push({ commandId: "seed-pr", threadId: "t-pr", commandType: "thread.pull-request.link", acceptedAt: T, now: T, effects: [],
    events: [{ id: "ev-seed-pr", type: "thread.pull-request-synced", threadId: "t-pr", providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { ...stored, pullRequests } }] });
}
// Links for the link syncs: spellings of one key (one is kept), a stack member with layers, a dismissed link, a watched link.
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const stored = JSON.parse(db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = 't-ls'").get().payload_json);
  db.close();
  const W = (head) => ({ startedAt: T, headSha: head, failedChecks: [], passed: false, passedChecks: [], remarksThrough: T, remarkIds: [], conflicting: false, wakes: 0 });
  const pr = (host, repository, number, source, extra = {}) => ({ host, repository, number, url: `https://github.com/${repository.toLowerCase()}/pull/${number}`, source, linkedAt: T, snapshot: null, stack: null, ...extra });
  const layers = { kind: "native", id: "stack-1", number: 3, url: "https://github.com/owner/c/pull/3", base: "main", layers: [{ number: 3, headBranch: "c1", state: "open" }, { number: 4, headBranch: "c2", state: "open" }] };
  const pullRequests = [
    pr("github.com", "owner/x", 1, "manual"), pr("GitHub.com", "Owner/X", 1, "manual", { watch: W("e2") }), pr("github.com", "owner/c", 3, "manual", { stack: layers }),
    pr("github.com", "owner/f", 6, "stack-dismissed"), pr("github.com", "owner/a", 9, "manual", { watch: W("wa") }), pr("GitHub.com", "Owner/S", 7, "manual"),
  ];
  seed.push({ commandId: "seed-ls", threadId: "t-ls", commandType: "thread.pull-request.link", acceptedAt: T, now: T, effects: [],
    events: [{ id: "ev-seed-ls", type: "thread.pull-request-synced", threadId: "t-ls", providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { ...stored, pullRequests } }] });
}
// Links for the watch commands: plain, watching (until checks and merged), a finished watch to restore,
// a dismissed link with a finished watch and a web URL, a link whose snapshot has checks pending.
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const stored = JSON.parse(db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = 't-pw'").get().payload_json);
  db.close();
  const W = (head, extra = {}) => ({ startedAt: T, headSha: head, failedChecks: [], passed: false, passedChecks: [], remarksThrough: T, remarkIds: [], conflicting: false, wakes: 0, awaitingBaseline: "all", ...extra });
  const pr = (repository, number, source, extra = {}) => ({ host: "github.com", repository, number, url: `https://github.com/${repository}/pull/${number}`, source, linkedAt: T, snapshot: null, stack: null, ...extra });
  const ended = W("old", { failedChecks: ["lint"], passed: true, passedChecks: ["build"], conflicting: true, rebaseRequired: true, awaitingBaseline: "checks", owedChecks: ["lint"], checksPending: true, checksAwaitedSince: T });
  const pullRequests = [
    pr("owner/a", 1, "manual"), pr("owner/b", 2, "manual", { watch: W("w2") }), pr("owner/c", 3, "manual", { watch: W("w3", { until: "merged" }) }),
    pr("owner/d", 4, "manual", { endedWatch: ended }), pr("owner/e", 5, "stack-dismissed", { endedWatch: W("old5"), repositoryWebUrl: "https://github.com/owner/e" }),
    pr("owner/f", 6, "manual", { snapshot: { state: "open", title: "T", headBranch: "f1", baseBranch: "main", isDraft: false, updatedAt: null, syncedAt: T, checksState: "pending" } }), pr("owner/g", 7, "manual", { endedWatch: W("old7", { checksPending: true }) }),
    // Watches for the sync commands to read (all started at T).
    pr("owner/k", 11, "manual", { watch: W("wk") }), pr("owner/l", 12, "manual", { watch: W("wl") }), pr("owner/m", 13, "manual", { watch: W("wm", { until: "merged" }) }), pr("owner/n", 14, "stack-dismissed", { watch: W("wn") }),
  ];
  seed.push({ commandId: "seed-pw", threadId: "t-pw", commandType: "thread.pull-request.link", acceptedAt: T, now: T, effects: [],
    events: [{ id: "ev-seed-pw", type: "thread.pull-request-synced", threadId: "t-pw", providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { ...stored, pullRequests } }] });
}
// Dismiss updates the request, its optional node and the first matching card. The card's run
// can differ from the node's. Pending questions can exist in each of these thread states.
const questionCard = (threadId, id, nodeId, requestId, runId, ordinal) => item(threadId, id, runId, ordinal,
  { nodeId, type: "user_input_request", status: "waiting", requestId, questions: [], responseMode: "message" });
const dismissSeeds = [
  ["t-dismiss", [
    runEvent("t-dismiss", "run-dismiss-node", 1, T), runEvent("t-dismiss", "run-dismiss-card", 2, T),
    plainNode("t-dismiss", "node-dismiss", "run-dismiss-node", "user_input_request", "waiting"),
    ask("t-dismiss", "rq-dismiss", "node-dismiss", { type: "message" }, T),
    questionCard("t-dismiss", "card-wrong-request", "node-dismiss", "rq-other", "run-dismiss-card", 1),
    questionCard("t-dismiss", "card-wrong-node", "node-other", "rq-dismiss", "run-dismiss-card", 2),
    questionCard("t-dismiss", "card-dismiss", "node-dismiss", "rq-dismiss", "run-dismiss-card", 3),
    questionCard("t-dismiss", "card-duplicate", "node-dismiss", "rq-dismiss", "run-dismiss-card", 4),
    ask("t-dismiss", "rq-limited", "node-limited", { type: "message" }, T),
    ask("t-dismiss", "rq-unresumable", "node-unresumable", { type: "not_resumable", reason: "Turn ended." }, T),
    ...["expired", "cancelled"].map((status) => {
      const event = ask("t-dismiss", `rq-${status}`, `node-${status}`, { type: "not_resumable", reason: "Turn ended." }, T);
      Object.assign(event.payload, { status, resolvedAt: T });
      return event;
    }),
  ]],
  ["t-settled-2", [plainNode("t-settled-2", "node-dismiss-settled", null, "user_input_request", "waiting"),
    ask("t-settled-2", "rq-dismiss-settled", "node-dismiss-settled", { type: "message" }, T)]],
  ["t-archived", [ask("t-archived", "rq-dismiss-archived", "node-dismiss-archived", { type: "message" }, T),
    item("t-archived", "card-dismiss-archived", null, 1, { nodeId: "node-dismiss-archived", type: "approval_request", status: "waiting", requestId: "rq-dismiss-archived", requestKind: "permission" })]],
  ["t-deleted", [ask("t-deleted", "rq-dismiss-deleted", "node-dismiss-deleted", { type: "message" }, T)]],
];
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const thread = db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?");
  for (const [threadId, creationSource] of [["t-dismiss-child", "server"], ["t-dismiss-native", "provider"]]) {
    const stored = JSON.parse(thread.get(threadId).payload_json);
    dismissSeeds.push([threadId, [
      { id: `ev-${threadId}`, type: "thread.metadata-updated", threadId, occurredAt: T, payload: {
        ...stored, creationSource, lineage: { relationshipToParent: "subagent", parentThreadId: "t-dismiss", rootThreadId: "t-dismiss" },
      } },
      ask(threadId, `rq-${threadId}`, `node-${threadId}`, { type: "message" }, T),
    ]]);
  }
  db.close();
}
for (const [threadId, events] of dismissSeeds) {
  seed.push({ commandId: `seed-dismiss-${threadId}`, threadId, commandType: "run.start", acceptedAt: T, now: T, effects: [], events });
}
// Workspace moves: a subagent thread, handoffs in each state, and a finished run whose checkpoint capture still waits.
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const stored = (threadId) => JSON.parse(db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?").get(threadId).payload_json);
  const handoff = { handoffId: "h1", environmentId: "env-2", label: "Other machine" };
  for (const [threadId, patch] of [
    ["t-mv-sub", { lineage: { relationshipToParent: "subagent", parentThreadId: "t-mv", rootThreadId: "t-mv" } }],
    ["t-mv-pending", { handoff: { state: "pending", ...handoff } }],
    ["t-mv-failed", { handoff: { state: "failed", ...handoff, lastError: "offline" } }],
    ["t-mv-departing", { handoff: { state: "departing", ...handoff } }],
    ["t-mv-departed", { handoff: { state: "departed", ...handoff, threadId: "t-mv-there" } }],
  ]) {
    seed.push({ commandId: `seed-mv-${threadId}`, threadId, commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
      { id: `ev-mv-${threadId}`, type: "thread.metadata-updated", threadId, occurredAt: T, payload: { ...stored(threadId), ...patch } },
    ] });
  }
  db.close();
  seed.push({ commandId: "seed-mv-cp", threadId: "t-mv-cp", commandType: "run.start", acceptedAt: T, now: T,
    effects: [{ id: "effect:checkpoint.capture:run-mvcp", commandId: "seed-mv-cp", threadId: "t-mv-cp", request: { type: "checkpoint.capture", runId: "run-mvcp", scopeId: "scope-mv" } }],
    events: [runEvent("t-mv-cp", "run-mvcp", 1, T)] });
}
const committed = await commit(dbA, seed);
if (committed.some((r) => r.error)) throw new Error(`run seeding failed: ${JSON.stringify(committed.filter((r) => r.error))}`);
// Destination projects for moves: usable, archived, deleted, and one whose folder is gone.
const [archDir, goneDir] = [join(dir, "arch"), join(dir, "gone")];
mkdirSync(archDir);
mkdirSync(goneDir);
let projectStep = 0;
const project = (command) => ({ command: { commandId: `seed-project-${++projectStep}`, ...command }, eventId: `ev-project-${projectStep}`, now: 1_700_000_000_000 + projectStep * 1000 });
await projectCommit(dbA, [
  project({ type: "project.create", projectId: "p-dest", title: "Dest", workspaceRoot: dir }),
  project({ type: "project.create", projectId: "p-arch", title: "Arch", workspaceRoot: archDir }),
  project({ type: "project.meta.update", projectId: "p-arch", archived: true }),
  project({ type: "project.create", projectId: "p-gone", title: "Gone", workspaceRoot: goneDir }),
  project({ type: "project.delete", projectId: "p-gone" }),
  project({ type: "project.create", projectId: "p-nodir", title: "No folder", workspaceRoot: join(dir, "missing") }),
  project({ type: "project.create", projectId: "p-adopt", title: "Adopt", workspaceRoot: join(dir, "adopt") }),
]);
copyFileSync(dbA, dbB);

const live = ["t-plain", "t-pinned", "t-settled", "t-archived", "t-deleted", "t-tagged"];
const dismiss = (threadId, requestId) => cmd("thread.user-input.dismiss", threadId, { requestId });
const dismissed = dismiss("t-dismiss", "rq-dismiss");
const missingQuestion = dismiss("t-dismiss", "rq-missing");
const missingThread = dismiss("t-dismiss-missing", "rq-dismiss");
const limitedDismiss = dismiss("t-dismiss", "rq-limited");
const tightLimit = { runtimeMode: "auto", interactionMode: "default" };
const dismissChecks = [
  dismiss("t-dismiss-child", "rq-dismiss"), // the id exists on another thread and is still pending
  dismissed, { ...dismissed }, { ...dismissed, threadId: "t-dismiss-child" }, dismiss("t-dismiss", "rq-dismiss"),
  missingQuestion, { ...missingQuestion }, missingThread, { ...missingThread },
  dismiss("t-dismiss", "rq-expired"), dismiss("t-dismiss", "rq-cancelled"), dismiss("t-dismiss", "rq-unresumable"),
  dismiss("t-tool", "rq-t1"), dismiss("t-block", "rq-b1"),
  { ...limitedDismiss, limit: tightLimit }, limitedDismiss, { ...limitedDismiss, limit: tightLimit },
  dismiss("t-settled-2", "rq-dismiss-settled"), dismiss("t-archived", "rq-dismiss-archived"), dismiss("t-deleted", "rq-dismiss-deleted"),
  dismiss("t-dismiss-child", "rq-t-dismiss-child"), dismiss("t-dismiss-native", "rq-t-dismiss-native"),
];
const move = (t, projectId, worktreePath, extra = {}) => cmd("thread.workspace.move", t, { projectId, worktreePath, expectedProjectId: "project-1", expectedWorktreePath: null, ...extra });
const there = { expectedProjectId: "p-dest" };
const moveChecks = [
  move("t-mv", "p-dest", null), // project changes: branch and branch pull request clear
  move("t-mv", "p-dest", null), // the thread has moved on: refused
  move("t-mv", "p-dest", null, there), // nothing changes: the event keeps the branch and time
  move("t-mv", "p-dest", dir, there), // a worktree: changes
  move("t-mv", "p-dest", dir, { ...there, expectedWorktreePath: dir }),
  move("t-mv", "p-dest", join(dir, "nope"), { ...there, expectedWorktreePath: dir }), // no such folder
  move("t-mv", "p-dest", dbA, { ...there, expectedWorktreePath: dir }), // a file, not a folder
  move("t-mv-same", "project-1", null), // never a project
  ...["p-gone", "p-arch", "p-nodir", "p-missing"].map((p) => move("t-mv-same", p, null)),
  move("t-mv-same", "p-dest", null, { expectedWorktreePath: "/x" }),
  move("t-mv-same", "p-dest", archDir), // any existing folder serves as the worktree
  move("t-mv-wt", "p-dest", dir, { expectedWorktreePath: dir }), // only the project changes
  move("t-mv-wt", "p-dest", dir, { expectedProjectId: "p-dest", expectedWorktreePath: dir }),
  move("t-deleted", "p-dest", null), move("t-archived", "p-dest", null), move("t-archived", "p-dest", null, { expectedProjectId: "zzz" }),
  move("t-mv-sub", "p-dest", null), move("t-mv-pending", "p-dest", null), move("t-mv-failed", "p-dest", null),
  move("t-pinned", "p-dest", null), move("t-queued", "p-dest", null), move("t-req", "p-dest", null), move("t-mv-cp", "p-dest", null), // a running run, a queued one, a pending request, a waiting checkpoint
];
const adopt = (threadId, projectId) => cmd("thread.project.adopt-folder", threadId, { projectId });
const adoptChecks = [
  { ...create("t-ad-root"), projectId: "p-adopt" }, // no worktree: the project's own root is the cwd
  adopt("t-ad", "p-adopt"), // the worktree is the project's folder: accepted, the worktree clears, the branch stays
  adopt("t-ad", "p-adopt"), // already there: accepted again, the time moves
  adopt("t-ad-root", "p-adopt"), adopt("t-ad-mis", "p-adopt"), adopt("t-ad-null", "p-adopt"), // another folder: refused
  adopt("t-ad-wt", "p-arch"), // an archived project is still a destination, as in the original
  adopt("t-ad-wt", "p-dest"), adopt("t-ad-gone", "p-gone"), adopt("t-ad-wt", "p-gone"), adopt("t-ad-wt", "p-missing"), adopt("t-ad-wt", "zzz"),
  adopt("t-deleted", "p-arch"), adopt("t-queued", "p-arch"), adopt("t-req", "p-arch"), // deleted, unfinished work
];
const checks = [...moveChecks, ...dismissChecks, ...adoptChecks, cmd("thread.active.reorder", "t-settled-2", { orderKey: "s1" }), cmd("thread.pin.reorder", "t-settled-2", { orderKey: "s2" })];
for (const t of live) {
  checks.push(
    cmd("thread.pin", t), cmd("thread.pin", t, { orderKey: "k1" }), cmd("thread.pin", t, { orderKey: "k2" }),
    cmd("thread.pin.reorder", t, { orderKey: "k3" }), cmd("thread.pin.reorder", t, { orderKey: "k3" }),
    cmd("thread.active.reorder", t, { orderKey: "z1" }),
    cmd("thread.unpin", t), cmd("thread.unpin", t), cmd("thread.pin.reorder", t, { orderKey: "k4" }),
    cmd("thread.active.reorder", t, { orderKey: "z2" }),
    cmd("thread.tag.set", t, { tag: "bug", tagged: true }), cmd("thread.tag.set", t, { tag: "ux", tagged: true }), cmd("thread.tag.set", t, { tag: "bug", tagged: false }), cmd("thread.tag.set", t, { tag: "none", tagged: false }),
    cmd("thread.auto-settle.set", t, { enabled: false }), cmd("thread.auto-settle.set", t, { enabled: false }), cmd("thread.auto-settle.set", t, { enabled: true }),
    cmd("thread.interaction-mode.set", t, { interactionMode: "plan" }), cmd("thread.interaction-mode.set", t, { interactionMode: "default" }),
    cmd("thread.unsettle", t), cmd("thread.unsettle", t, { restoreUnsettledAt: "2026-01-02T03:04:05.000Z" }), cmd("thread.unsettle", t, { restoreUnsettledAt: null }), cmd("thread.unsettle", t, { restoreUnsettledAt: "not a time" }),
    cmd("thread.unarchive", t), cmd("thread.unarchive", t),
    cmd("thread.mark-unread", t), cmd("thread.mark-unread", t),
    cmd("thread.settle", t, { expectedLatestRunId: "run-other" }), cmd("thread.settle", t), cmd("thread.settle", t), cmd("thread.settle", t, { settledAt: "2026-01-05T00:00:00.000Z" }),
    cmd("thread.archive", t), cmd("thread.archive", t), cmd("thread.settle", t), cmd("thread.unarchive", t),
    cmd("thread.unsettle", t), cmd("thread.settle", t, { settledAt: "2026-01-06T00:00:00.000Z" }),
  );
}
checks.push(cmd("thread.settle", "t-pinned", { expectedLatestRunId: "run-k2" }), cmd("thread.settle", "t-pinned", { expectedLatestRunId: "run-k1" }), cmd("thread.settle", "t-plain", { expectedLatestRunId: "run-p1" }), cmd("thread.archive", "t-busy"), cmd("thread.settle", "t-busy"), cmd("thread.archive", "t-settled-2"),
  cmd("thread.settle", "t-link"), cmd("thread.archive", "t-link"), cmd("thread.archive", "t-prep"), cmd("thread.archive", "t-queue2"), cmd("thread.unarchive", "t-prep"), cmd("thread.archive", "t-prep"),
  cmd("thread.settle", "t-block"), cmd("thread.settle", "t-tool"), cmd("thread.settle", "t-typed"), cmd("thread.settle", "t-queued"), cmd("thread.settle", "t-ask"), cmd("thread.settle", "t-ask"), cmd("thread.unsettle", "t-ask"), cmd("thread.settle", "t-ask"),
  cmd("thread.archive", "t-parent"), cmd("thread.unarchive", "t-parent"), cmd("thread.archive", "t-parent"), cmd("thread.unarchive", "sc-1"), cmd("thread.unarchive", "t-parent"),
  cmd("thread.archive", "sc-1"), cmd("thread.unarchive", "sc-1"),
  cmd("thread.archive", "t-cohort"), cmd("thread.archive", "t-cohort2"), cmd("thread.settle", "t-wake"),
  ...["t-bg", "t-bg-sub", "t-bg-tool", "t-bg-aw", "t-bg-free", "t-bg-rb"].map((t) => cmd("thread.settle", t)));
// Runtime mode and tools: no detach here (Codex switches modes in place; no live session or unchanged
// tools), unfinished runs and pending requests refuse changed tools, equal tools in any key order pass.
const mode = (t, runtimeMode) => cmd("thread.runtime-mode.set", t, { runtimeMode });
const tools = (t, toolOverrides) => cmd("thread.tool-overrides.set", t, { toolOverrides });
checks.push(mode("t-plain", "approval-required"), mode("t-plain", "approval-required"), mode("t-deleted", "auto"), mode("t-archived", "auto"), mode("t-plain", "full-access"),
  tools("t-plain", { mcpServers: {}, skills: {} }), tools("t-acp", {}), tools("t-queued", {}), tools("t-queued", { skills: { review: false } }), tools("t-block", { skills: { review: false } }), tools("t-req", { skills: { review: false } }),
  tools("t-settled-2", { mcpServers: { github: false, linear: true }, skills: { review: true } }), tools("t-block", { skills: {} }),
  tools("t-settled-2", { skills: { review: true }, mcpServers: { linear: true, github: false } }), tools("t-settled-2", { mcpServers: { github: true, linear: true }, skills: { review: true } }),
  tools("t-deleted", {}), tools("t-archived", { skills: { x: true } }));
// Metadata: renames (the title effect only when the title changes), title regeneration, branch and
// worktree on threads with no live session, the expected-state checks, an empty-thread check.
const meta = (t, extra) => cmd("thread.metadata.update", t, extra);
checks.push(meta("t-settled-2", { title: "Renamed" }), meta("t-settled-2", { title: "Renamed" }), meta("t-settled-2", { regenerateTitle: true }), meta("t-settled-2", { regenerateTitle: false }),
  meta("t-settled-2", { regenerateTitle: true, title: "Both" }), meta("t-settled-2", { branch: "feat/x", worktreePath: "/w2" }), meta("t-settled-2", { expectedWorktreePath: "/other", title: "No" }),
  meta("t-settled-2", { expectedWorktreePath: "/w2", expectedBranch: "feat/x", worktreePath: null, branch: null }), meta("t-settled-2", { expectedBranch: "feat/x", title: "No" }),
  meta("t-queued", { expectedWorktreePath: null, expectedBranch: null, title: "Q" }), meta("t-plain", { worktreePath: null }), meta("t-plain", { expectedEmpty: true, title: "No" }),
  meta("t-req", { expectedEmpty: true, title: "No" }), meta("t-msg", { expectedEmpty: true, title: "No" }), meta("t-acp", { expectedEmpty: true, title: "Still empty" }), meta("t-acp", { expectedEmpty: false, branch: "b" }),
  meta("t-deleted", { title: "Gone" }),
  ...[["t-plain", "2026-03-01T00:00:00Z"], ["t-plain", "2026-02-01T00:00:00.000Z"], ["t-plain", "2026-03-01T00:00:00.000Z"], ["t-plain", "2026-02-01T00:00:00.000Z", true, "Fix  Bug"],
    ["t-plain", "2026-02-01T00:00:00.000Z", true, "fix bug"], ["t-plain", "2026-04-01T00:00:00.000Z", true, "other"], ["t-plain", "2026-04-01T00:00:00.000Z", true, ""], ["t-plain", "2026-04-01T00:00:00.000Z", false],
    ["t-settled", "2026-01-01T00:00:00.000Z", true, "fix bug"], ["t-pinned", "2026-01-01T00:00:00.000Z", true], ["t-tagged", "2026-05-01T00:00:00.000Z", true, "x".repeat(40)],
    ["t-archived", "2026-05-01T00:00:00.000Z"], ["t-deleted", "2026-05-01T00:00:00.000Z"], ["t-acp", "2026-02-30T00:00:00.000Z"], ["t-acp", "2026-05-01T00:00:00+07:00", true, "🎉".repeat(20)]]
    .map(([t, visitedAt, opened, searchQuery]) => cmd("thread.visit", t, { visitedAt, ...(opened === undefined ? {} : { opened }), ...(searchQuery === undefined ? {} : { searchQuery }) })),
  // Pull request links: a new link and the same one again, an equal key in another spelling, a URL
  // already linked under another key, link sources against a tombstone, unlinks with and without a tombstone.
  ...[["link", "t-settled-2", "github.com", "o/new", 9, "manual", { repositoryWebUrl: "https://github.com/o/new" }], ["link", "t-settled-2", "github.com", "o/new", 9, "agent"], ["link", "t-settled-2", "GitHub.com", "O/New", 9, "manual"],
    ["link", "t-settled-2", "github.com", "o/other", 10, "manual", { url: "https://github.com/o/new/pull/9" }], ["link", "t-settled-2", "github.com", "o/new", 11, "created", { url: "not a url" }],
    ["unlink", "t-settled-2", "github.com", "o/new", 9], ["unlink", "t-settled-2", "github.com", "o/new", 9], ["link", "t-settled-2", "github.com", "o/new", 9, "stack"], ["unlink", "t-settled-2", "github.com", "o/new", 9],
    ["link", "t-settled-2", "github.com", "o/new", 9, "stack-dismissed"], ["link", "t-settled-2", "github.com", "o/new", 9, "agent", { repositoryWebUrl: "https://github.com/o/new2" }],
    ["unlink", "t-pr", "github.com", "owner/x", 1], ["unlink", "t-pr", "github.com", "owner/b", 2], ["unlink", "t-pr", "github.com", "owner/c", 4], ["unlink", "t-pr", "github.com", "owner/c", 3], ["unlink", "t-pr", "github.com", "owner/e", 5],
    ["link", "t-pr", "github.com", "owner/f", 6, "stack"], ["link", "t-pr", "github.com", "owner/f", 6, "manual"], ["link", "t-pr", "github.com", "owner/b", 2, "created"], ["unlink", "t-pr", "github.com", "owner/y", 7], ["unlink", "t-pr", "github.com", "owner/s", 8],
    ["link", "t-deleted", "github.com", "o/r", 1, "manual"], ["unlink", "t-archived", "github.com", "o/r", 1]]
    .map(([op, t, host, repository, number, source, extra = {}]) => cmd(`thread.pull-request.${op}`, t, { host, repository, number,
      ...(op === "link" ? { url: `https://github.com/${repository.toLowerCase()}/pull/${number}`, source, ...extra } : {}) })),
  // Issue links: the key compares host and scope case-blind, the issue key exactly; a second link
  // and an unknown unlink leave the thread as it was.
  ...[["link", "t-settled-2", "github", "GitHub.com", "Owner/Repo", "12"], ["link", "t-settled-2", "github", "github.com", "owner/repo", "12"], ["link", "t-settled-2", "github", "github.com", "owner/repo", "13"],
    ["link", "t-settled-2", "linear", "linear.app", "team", "ENG-1"], ["link", "t-settled-2", "github", "github.com", "Owner/Repo", "12a"], ["unlink", "t-settled-2", "github", "GITHUB.COM", "owner/REPO", "12"],
    ["unlink", "t-settled-2", "github", "github.com", "owner/repo", "12"], ["unlink", "t-settled-2", "linear", "linear.app", "team", "eng-1"], ["link", "t-archived", "github", "github.com", "o/r", "1"],
    ["unlink", "t-plain", "github", "github.com", "o/r", "1"], ["link", "t-deleted", "github", "github.com", "o/r", "1"]]
    .map(([op, t, tracker, host, scope, key]) => cmd(`thread.issue.${op}`, t, { tracker, host, scope, key,
      ...(op === "link" ? { projectId: "project-1", url: `https://${host}/${scope}/issues/${key}`, displayKey: `#${key}`, title: `Issue ${key}`, source: key === "13" ? "agent" : "manual" } : {}) })), meta("t-archived", { title: "Archived rename" }), meta("t-acp", {}));
// Title generation completions race newer requests and manual renames; only the current request
// may change the title or clear the pending request. Its provider-title effect is queued only on change.
const titleRequest = extra => meta("t-title", { regenerateTitle: true, ...extra });
const titleComplete = (requestId, extra = {}, thread = "t-title") => cmd("thread.title.regeneration.complete", thread, { requestId, ...extra });
const titleA = titleRequest({ title: "Manual title" }), titleB = titleRequest({}), titleC = titleRequest({}), titleD = titleRequest({});
const titleE = titleRequest({}), titleF = titleRequest({}), titleG = titleRequest({});
const completeA = titleComplete(titleA.commandId, { title: "Generated title", outcome: { status: "renamed" } });
checks.push(create("t-title"), titleA, titleComplete("stale", { title: "Ignore stale title" }), completeA, { ...completeA },
  titleComplete(titleA.commandId, { title: "Ignore completed request" }), titleB,
  titleComplete(titleB.commandId, { outcome: { status: "failed", message: "No title generated." } }), titleC,
  titleComplete(titleC.commandId, { title: "Generated title", outcome: { status: "unchanged" } }), titleD, titleComplete(titleD.commandId),
  titleE, titleF, titleComplete(titleE.commandId, { title: "Ignore older generation" }),
  titleComplete(titleF.commandId, { title: "Newest title", outcome: { status: "renamed" } }), titleG,
  meta("t-title", { title: "User override" }), titleComplete(titleG.commandId, { title: "Ignore after manual rename" }),
  titleComplete("stale", {}, "t-archived"), titleComplete("stale", {}, "t-deleted"));
// Pull request watches: start (fresh, again, until merged, back to checks), stop, restore from a finished
// watch (checks pending from the caller, the snapshot, or the finished watch), the caller's expectation of
// the finished watch, a dismissed link brought back, a link made by the watch, no link to watch, spellings
// of the key, and the refusals (settled or archived, stopped agent watches).
const watch = (t, number, repository, extra = {}) => cmd("thread.pull-request.watch", t, { host: "github.com", repository, number, watching: true, ...extra });
const newLink = { url: "https://github.com/owner/h/pull/8", source: "agent", repositoryWebUrl: "https://github.com/owner/h" };
checks.push(watch("t-pw", 1, "owner/a"), watch("t-pw", 1, "owner/a"), watch("t-pw", 1, "owner/a", { until: "merged" }), watch("t-pw", 1, "owner/a", { until: "merged" }), watch("t-pw", 1, "owner/a", { until: "checks" }),
  watch("t-pw", 1, "owner/a", { watching: false }), watch("t-pw", 1, "owner/a", { watching: false }),
  watch("t-pw", 2, "owner/b", { until: "checks" }), watch("t-pw", 2, "owner/b", { watching: false, until: "merged" }), watch("t-pw", 3, "owner/c", { until: "checks" }), watch("t-pw", 3, "owner/c", { until: "merged" }),
  watch("t-pw", 4, "owner/d", { expectedEndedWatch: "2020-01-01T00:00:00.000Z" }), watch("t-pw", 4, "owner/d", { expectedEndedWatch: null }), watch("t-pw", 4, "owner/d", { expectedEndedWatch: T, checksPending: false }),
  watch("t-pw", 6, "owner/f"), watch("t-pw", 7, "owner/g", { checksPending: false, expectedEndedWatch: T }), watch("t-pw", 5, "owner/e", { expectedEndedWatch: "2020-01-01T00:00:00.000Z" }),
  watch("t-pw", 5, "owner/e"), watch("t-pw", 5, "owner/e", { link: { url: "https://github.com/owner/e/pull/5", source: "manual" } }),
  watch("t-pw", 8, "owner/h"), watch("t-pw", 8, "owner/h", { watching: false, link: newLink }), watch("t-pw", 8, "owner/h", { link: newLink, checksPending: true, until: "merged" }), watch("t-pw", 8, "owner/h", { link: newLink }),
  watch("t-pw", 9, "owner/i", { link: { url: "https://github.com/owner/i/pull/9", source: "manual" } }), watch("t-pw", 1, "Owner/A", { host: "GitHub.com" }), watch("t-pw", 1, "owner/a", { host: " github.com ", watching: false }),
  watch("t-settled-2", 1, "owner/a"), watch("t-settled-2", 1, "owner/a", { watching: false }), watch("t-deleted", 1, "owner/a"), watch("t-archived", 1, "owner/a", { watching: false }),
  watch("t-stop", 1, "owner/a", { link: { url: "https://github.com/owner/a/pull/1", source: "agent" } }), watch("t-stop", 1, "owner/a", { link: { url: "https://github.com/owner/a/pull/1", source: "manual" } }),
  watch("t-stop-cancelled", 1, "owner/a", { link: { url: "https://github.com/owner/a/pull/1", source: "agent" } }), watch("t-stop-old", 1, "owner/a", { link: { url: "https://github.com/owner/a/pull/1", source: "agent" } }),
  watch("t-plain", 1, "owner/a", { link: { url: "https://github.com/owner/a/pull/1", source: "agent" } }),
  // Watch syncs (no wake, no other watches): a read keeps the watch's `until`; a push that cleared the checks
  // answer during the read keeps it cleared; a null watch ends it (with the finished state the sender gives, or
  // the last saved one); a watch that started at another time, an ended one, a dismissed stack link and an unknown link are refused.
  ...(() => {
    const SW = (head, extra = {}) => ({ startedAt: T, headSha: head, failedChecks: [], passed: false, passedChecks: [], remarksThrough: T, remarkIds: [], conflicting: false, wakes: 0, ...extra });
    const sync = (number, repository, extra = {}) => cmd("thread.pull-request-watch.sync", "t-pw", { host: "github.com", repository, number, startedAt: T, watch: SW("s"), ...extra });
    return [
      sync(3, "owner/c", { watch: SW("s1", { failedChecks: ["lint"] }) }), sync(3, "owner/c", { watch: SW("s2", { until: "checks" }) }),
      sync(3, "owner/c", { watch: SW("s3", { checksPending: true }), checksPendingBefore: true }), sync(3, "owner/c", { watch: SW("s4", { checksPending: true }) }),
      sync(3, "owner/c", { watch: SW("s5", { checksPending: false }), checksPendingBefore: true }), sync(3, "Owner/C", { host: "GitHub.com", watch: SW("s6", { passed: true }) }),
      sync(11, "owner/k", { watch: null }), sync(12, "owner/l", { watch: null, endedWatch: SW("final", { passed: true, passedChecks: ["build"] }) }),
      sync(13, "owner/m", { startedAt: "2020-01-01T00:00:00.000Z" }), sync(13, "owner/m", { watch: SW("s7"), others: [] }), sync(11, "owner/k"), sync(4, "owner/d"), sync(99, "owner/zz"), sync(14, "owner/n"), sync(13, "owner/m", { watch: null }),
    ];
  })(),
  // Archived but not settled: archive ends the watches, and only a stop is still allowed.
  cmd("thread.archive", "t-pw"), watch("t-pw", 1, "owner/a"), watch("t-pw", 2, "owner/b", { watching: false }));
// checks-reopen: clears the checks answer a live watch holds (a new thread, watched with checksPending), a repeat
// finds none and emits nothing; an archived thread (its watches ended), a deleted one and a plain one are unchanged.
const reopen = (t) => cmd("thread.pull-request-watch.checks-reopen", t);
checks.push(create("t-reopen"), watch("t-reopen", 9, "owner/i", { link: { url: "https://github.com/owner/i/pull/9", source: "manual" }, checksPending: true }), reopen("t-reopen"), reopen("t-reopen"), reopen("t-plain"), reopen("t-pw"), reopen("t-deleted"), reopen("t-archived"));
// Link syncs: the host's read of a link (snapshot, stack, its own address), a spelling of the key brought to the
// canonical one, a dismissed or watched link, a link the thread lacks (refused: no event), a deleted thread. Then discovery
// of the branch's pull request: what it expected must still hold (branch, worktree, legacy links, the project and its
// folder), an archived or deleted thread is refused, a settled one is not, and the stored branch pull request is
// replaced or cleared.
{
  const snap = { state: "open", title: "T", headBranch: "f1", baseBranch: "main", isDraft: false, updatedAt: null, syncedAt: T, checksState: "pending" };
  const stack = { kind: "native", id: "stack-9", number: 3, url: "https://github.com/owner/c/pull/3", base: "main", layers: [{ number: 3, headBranch: "c1", state: "open" }] };
  const lsync = (number, repository, extra = {}) => cmd("thread.pull-request-link.sync", "t-ls", { host: "github.com", repository, number, snapshot: snap, stack: null, ...extra });
  const root = dir;
  const discover = (t, branchPullRequest, expected = {}, extra = {}) => cmd("thread.pull-request.sync", t, { projectId: "p-dest", snapshotSequence: 0, expected: { workspaceRoot: root, branch: null, worktreePath: null, linkedPullRequest: null, branchPullRequest: null, ...expected }, branchPullRequest, ...extra });
  const branch = { projectId: "project-1", repository: "owner/br", number: 5, url: "https://github.com/owner/br/pull/5" };
  checks.push(lsync(1, "owner/x"), lsync(1, "Owner/X", { host: "GitHub.com", snapshot: { ...snap, state: "merged" } }), lsync(3, "owner/c", { stack }), lsync(3, "owner/c", { url: "https://github.com/owner/c/pull/3?via=host", stack: null }),
    lsync(6, "owner/f"), lsync(9, "owner/a"), lsync(99, "owner/zz"), lsync(1, "owner/x", { stack: null }), lsync(7, "owner/s"),
    cmd("thread.pull-request-link.sync", "t-deleted", { host: "github.com", repository: "owner/a", number: 1, snapshot: snap, stack: null }),
    discover("t-disc", branch), discover("t-disc", branch), discover("t-disc", null), discover("t-disc", null, { branchPullRequest: branch }), discover("t-disc", null),
    discover("t-disc", branch, { branch: "main" }), discover("t-disc", branch, { worktreePath: root }), discover("t-disc", branch, { linkedPullRequest: branch }), discover("t-disc", branch, { workspaceRoot: root + "-other" }),
    discover("t-disc", branch, {}, { projectId: "project-1" }), discover("t-disc", branch, {}, { projectId: "p-missing" }), discover("t-disc", branch, {}, { projectId: "p-gone" }),
    discover("t-disc-settled", branch), discover("t-disc-archived", branch), discover("t-archived", branch), discover("t-deleted", branch));
}
// A caller's mode limit (MCP tools) is rechecked against the thread's modes after the receipt check;
// its refusal records no receipt, so the same command passes once the limit allows it.
const limited = (t, runtimeMode, interactionMode, id) => ({ ...cmd("thread.tag.set", t, { tag: "limit", tagged: true }), ...(id ? { commandId: id } : {}), limit: { runtimeMode, interactionMode } });
checks.push(limited("t-plain", "auto", "default", "lim-1"), limited("t-plain", "full-access", "plan", "lim-1"), limited("t-plain", "full-access", "default", "lim-1"), limited("t-plain", "auto", "default", "lim-1"),
  limited("t-deleted", "approval-required", "plan"), limited("t-archived", "auto-accept-edits", "default"), { ...cmd("thread.interaction-mode.set", "t-tagged", { interactionMode: "plan" }), limit: { runtimeMode: "full-access", interactionMode: "plan" } },
  limited("t-tagged", "full-access", "plan"), { ...cmd("thread.archive", "t-parent"), limit: { runtimeMode: "auto", interactionMode: "plan" } });
// thread.create: a new thread, one with a renamed title and tool overrides, ids taken by a live
// thread and by a tombstone, a retry. thread.delete: a fresh thread used only if unused, threads in
// use (receipt only), runs, attempts, nodes, requests, cohorts and sessions of the seeded threads, a
// parent with its side chats, a deleted thread deleted again, a retry; then create over a tombstone.
const created = cmd("thread.create", "t-new", { projectId: "project-1", title: "New", modelSelection, runtimeMode: "auto", interactionMode: "plan", branch: "main", worktreePath: "/w", createdBy: "agent", creationSource: "web" });
checks.push(created, { ...created }, { ...create("t-new2"), titleRenamed: true, toolOverrides: { mcpServers: { github: false }, skills: { review: true } } }, create("t-plain"), create("t-deleted"),
  { ...cmd("thread.delete", "t-new2"), onlyIfUnused: true }, { ...cmd("thread.delete", "t-plain"), onlyIfUnused: true }, { ...cmd("thread.delete", "t-ask"), onlyIfUnused: true });
const deletion = cmd("thread.delete", "t-prep");
checks.push(deletion, { ...deletion }, ...["t-block", "t-cohort2", "t-busy", "t-tagged", "t-wake", "t-parent", "t-deleted", "t-queued", "t-cohort3"].map((t) => cmd("thread.delete", t)), create("t-new2"), create("t-prep"));
// A retry replays the first answer; an id reused on another thread conflicts; a rejection is remembered.
const first = cmd("thread.pin", "t-plain");
checks.push(first, { ...first }, { ...first, threadId: "t-tagged" });
const rejected = cmd("thread.unarchive", "t-plain");
checks.push(rejected, { ...rejected });
// Adoption lifts the fence once; a retry replays it, and an adopted, origin-less, deleted or missing thread is refused.
const adopt_ = (threadId) => cmd("thread.link-origin.adopt", threadId);
const adoptFirst = adopt_("t-lo");
checks.push(adoptFirst, { ...adoptFirst }, adopt_("t-lo"), adopt_("t-lo-full"), adopt_("t-plain"), adopt_("t-lo-arch"), adopt_("t-lo-del"));
const original = await run(dbA, checks);

// What the original did: its clock and event ids per command.
const read = new DatabaseSync(dbA, { readOnly: true });
const receipt = (id) => read.prepare("SELECT accepted_at FROM orchestration_command_receipts WHERE command_id = ?").get(id);
const eventsOf = (id) => read.prepare("SELECT event_id FROM orchestration_events WHERE command_id = ? ORDER BY sequence").all(id).map((r) => r.event_id);
// The original's clock, replayed by event: each event's time, and the receipt's for a command
// that wrote none.
const timesOf = (id) => read.prepare("SELECT occurred_at FROM orchestration_events WHERE command_id = ? ORDER BY sequence").all(id).map((r) => Date.parse(r.occurred_at));
const steps = checks.map(({ limit, ...command }) => ({
  command,
  ...(limit ? { limit } : {}),
  eventIds: [...eventsOf(command.commandId), "unused"],
  eventTimes: timesOf(command.commandId),
  receiptTime: Date.parse(receipt(command.commandId)?.accepted_at ?? "2026-01-01T00:00:00.000Z"),
}));
read.close();
const rustRun = (db, name, list) => {
  writeFileSync(join(dir, `${name}.steps.json`), JSON.stringify(list));
  const out = join(dir, `${name}.json`);
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "dispatch_steps", "--", "--ignored", "--nocapture"], {
    stdio: "inherit",
    env: { ...process.env, T3_DISPATCH_DB: db, T3_DISPATCH_STEPS: join(dir, `${name}.steps.json`), T3_DISPATCH_OUT: out },
  });
  return JSON.parse(readFileSync(out, "utf8"));
};
const rust = rustRun(dbB, "rust", steps);

const J = JSON.stringify;
const sortKeys = (v) => (Array.isArray(v) ? v.map(sortKeys) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sortKeys(v[k])])) : v);
const norm = (v) => { if (typeof v !== "string" || !/^[[{]/.test(v)) return v; try { return sortKeys(JSON.parse(v)); } catch { return v; } };
const dump = (path) => {
  const db = new DatabaseSync(path, { readOnly: true });
  const result = {};
  for (const { name } of db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts%' AND name NOT LIKE '%migrations%' ORDER BY name").all()) {
    const q = db.prepare(`SELECT * FROM ${name}`);
    q.setReadBigInts(true);
    const rows = q.all().map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => !(name === "orchestration_v2_projection_metadata" && k === "updated_at") && !(name === "orchestration_v2_effect_outbox" && ["available_at", "created_at", "updated_at", "completed_at"].includes(k))).map(([k, v]) => [k, typeof v === "bigint" ? String(v) : norm(v)])));
    rows.sort((a, b) => (J(a) < J(b) ? -1 : 1));
    if (rows.length) result[name] = rows;
  }
  return result;
};
let bad = 0;
const declined = rust.map((r, i) => (r.declined ? i : -1)).filter((i) => i >= 0);
const drift = checks.map((c, i) => [c, original[i], rust[i]]).filter(([, o, r]) => J(sortKeys(o)) !== J(sortKeys(r)));
if (drift.length) { bad++; const [c, o, r] = drift[0]; console.log(`answers DIFFER in ${drift.length} of ${checks.length}; first ${J(c)}\n  original ${J(o)}\n  rust     ${J(r)}`); }
else console.log(`answers: ${checks.length} match (${original.filter((o) => o.ok).length} ok, ${original.filter((o) => o.ok?.replayed).length} replayed, ${original.filter((o) => o.err).length} refused)`);
const moveResults = original.slice(0, moveChecks.length);
if (!drift.length) console.log(`workspace moves: ${moveResults.length} match (${moveResults.filter((o) => o.ok).length} accepted, ${moveResults.filter((o) => o.err).length} refused)`);
const dismissResults = original.slice(moveChecks.length, moveChecks.length + dismissChecks.length);
if (!drift.length) console.log(`user input dismissals: ${dismissResults.length} match (${dismissResults.filter((o) => o.ok && !o.ok.replayed).length} accepted, ${dismissResults.filter((o) => o.ok?.replayed).length} replayed, ${dismissResults.filter((o) => o.err).length} refused)`);
const adoptResults = original.slice(moveChecks.length + dismissChecks.length, moveChecks.length + dismissChecks.length + adoptChecks.length);
if (!drift.length) console.log(`folder adoptions: ${adoptResults.length} match (${adoptResults.filter((o) => o.ok).length} accepted, ${adoptResults.filter((o) => o.err).length} refused)`);
const [a, b] = [dump(dbA), dump(dbB)];
for (const t of new Set([...Object.keys(a), ...Object.keys(b)])) {
  if (J(a[t]) === J(b[t])) continue;
  bad++;
  const x = a[t] ?? [], y = b[t] ?? [];
  const k = Math.max(0, x.findIndex((r, i) => J(r) !== J(y[i])));
  console.log(`${t}: DIFFER (original ${x.length} rows, rust ${y.length}) at ${k}\n  original ${J(x[k] ?? null).slice(0, 600)}\n  rust     ${J(y[k] ?? null).slice(0, 600)}`);
}
if (declined.length) { bad++; console.log(`Rust declined ${declined.length} checked commands; first ${J(checks[declined[0]])}: ${rust[declined[0]].declined}`); }
// Cases left to the original: Rust must decline them and write nothing.
const dbC = join(dir, "probe.sqlite");
copyFileSync(dbB, dbC);
// A request from an unknown schema must go to the original without recording a refusal.
const probeDb = new DatabaseSync(dbC);
probeDb.prepare("UPDATE orchestration_v2_projection_runtime_requests SET payload_json = json_set(payload_json, '$.kind', 'unknown-kind') WHERE runtime_request_id = ?").run("rq-unresumable");
probeDb.close();
const probeBefore = J(dump(dbC));
const probes = [cmd("thread.pull-request.link", "t-settled-2", { host: "gitlab.com", repository: "g/r", number: 1, url: "https://gitlab.com/g/r/-/merge_requests/1", source: "manual" }),
  cmd("thread.pull-request.unlink", "t-legacy", { host: "github.com", repository: "o/legacy", number: 3 }), meta("t-settled-2", { continuation: { messageId: "m-c", text: "go" } }), meta("t-settled-2", { limitRecovery: null }), meta("t-settled-2", { linkedPullRequest: null }), meta("t-acp", { worktreePath: "/moved" }), mode("t-acp", "auto"), tools("t-acp", { skills: { review: false } }), cmd("thread.settle", "t-missing"), cmd("thread.delete", "t-att"), { ...create("t-new3"), initialMessage: { messageId: "m-1", text: "hi", attachments: [] } }];
probes.push(watch("t-pw", 10, "g/r", { host: "gitlab.com", watching: false, link: { url: "https://gitlab.com/g/r/-/merge_requests/10", source: "manual" } }), watch("t-pw", 11, "owner/k", { watching: false, link: { url: "https://git.example.com/owner/k/pull/11", source: "manual" } }),
  watch("t-legacy", 3, "o/legacy"), dismiss("t-dismiss", "rq-unresumable"));
// A move that ends a live session (a probe of its background work) or leaves a departed thread stays with the original.
probes.push(move("t-mv-live", "p-dest", null), move("t-mv-departing", "p-dest", null), move("t-mv-departed", "p-dest", null));
// A sync that wakes the thread and one that reports other watches stay with the original.
const syncProbe = (extra) => cmd("thread.pull-request-watch.sync", "t-pw", { host: "github.com", repository: "owner/c", number: 3, startedAt: T, watch: null, ...extra });
probes.push(syncProbe({ wake: { messageId: "m-wake", text: "checks failed", notification: {} } }), syncProbe({ others: [{ host: "github.com", repository: "owner/k", number: 11, startedAt: T, watch: null }] }));
// A discovery that replaces the legacy link rewrites links by legacy keys: it stays with the original.
probes.push(cmd("thread.pull-request.sync", "t-disc", { projectId: "p-dest", snapshotSequence: 0, expected: { workspaceRoot: dir, branch: null, worktreePath: null, linkedPullRequest: null, branchPullRequest: null }, branchPullRequest: null, linkedPullRequest: { projectId: "project-1", repository: "o/r", number: 1, url: "https://github.com/o/r/pull/1" } }));
const probed = rustRun(dbC, "probe", probes.map((command) => ({ command, eventIds: ["unused"], eventTimes: [], receiptTime: Date.parse(T) })));
const notDeclined = probed.filter((r) => !r.declined);
const probeUnchanged = J(dump(dbC)) === probeBefore;
if (notDeclined.length || !probeUnchanged) { bad++; console.log(`probes: ${notDeclined.length} of ${probes.length} not declined, database ${probeUnchanged ? "unchanged" : "CHANGED"}: ${J(probed)}`); }
else console.log(`probes: ${probes.length} declined (${probed.map((r) => r.declined).join("; ")}), database unchanged`);
console.log(`${checks.length} commands, ${declined.length} declined by Rust, tables with rows ${Object.keys(a).length}, events ${a.orchestration_events?.length}`);
process.exit(bad ? 1 : 0);
