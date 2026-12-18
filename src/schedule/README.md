# Schedule service (long-task signals)

The durable schedule of long tasks. The plan of record is the ponderer run and its definition
revisions in WFE; this service holds the actionable portion ponderer handed over for a revision,
decides which signal is due, delivers it through WFE's own dispatch and receipt path, and shows
intention beside what happened. It decides nothing about a plan's content (ponderer), about
admission (warden) or about results (the working project). OSC, LTC and Art-Net delivery
(signaller's own tools, not part of this repository) keep their own timing and transport and do not pass through here.

Start: `python3 src/schedule/server.py` (project service `schedule`, port 8799; data in
`$AGDEV_SERVICE_DATA/schedule.db`; reads WFE at `$AGDEV_CORE_URL`, acts with `wfe … --by signaller`).
The core's address comes from `AGDEV_CORE_URL` only (the core gives it to every service: its own address as a browser
opens it); there is no default, and without it the service stops at start with one line naming the variable. The
recurring task's JSON carries `core_origin` (that address without a path), which the page uses for its
"Adopted manifest" link (`<core origin>/hangout/?manifest=…`); no port is written in the page. The source names no
installation or node: the services `todo` and `schedule` run on each installation's default node.

| Method | Path | What |
| --- | --- | --- |
| POST | `/api/plans` | ponderer hands over the actionable portion of the plan revision in force (below) |
| GET | `/task/<project>/<workflow>/<run>` | the task's view; `/api/tasks/<…>` is the same as JSON |
| POST | `/api/reports?plan=<run>&action=<id>&name=<short-name>[&update=1]` | a worker's milestone or early finding (body: text). One milestone per name on the dispatched action: the first post is delivered to the plan's run once; a repeat is kept as evidence; `update=1` is a material correction that cites the earlier report and is delivered once more (*Milestones*) |
| POST | `/api/events?plan=<run>&name=<event>` | a named event happened; triggers and dependencies read it |
| GET | `/api/plans`, `/health`, `/help` | |

## The plan document

```json
{
  "run": "ponderer/long-task/run-001",
  "revision": "r2",
  "status": "active",
  "objective": "The current objective, in a sentence or two.",
  "first_result": "The first useful result.",
  "producer": "myproject/freework",
  "informs": "The decision that result will inform.",
  "decision": {"text": "What was decided in this revision.", "reason": "Why.", "evidence": ["report early-finding of investigate", "d1 #3 completed"], "by": "ponderer", "delegation": "what the person left to ponderer"},
  "next_decision": "Who decides what next, e.g. 'ponderer, when the final report is back'.",
  "actions": [
    {"id": "investigate", "kind": "request", "node": "investigate", "recipient": "myproject/freework",
     "trigger": {"in": "2m"}, "after": [],
     "request": "The request text the recipient receives.",
     "expects": "an early finding (report 'early-finding'), then the final report",
     "awaits": [{"event": "early-finding", "from": "myproject/freework", "for": "follow-up",
                 "check": {"in": "5m", "from": "start"}, "why": "the follow-up is only worth doing if the cause is confirmed"}],
     "can_wait": {"why": "nothing else waits for it today", "resume": "as soon as the short request beside it is admitted or done"},
     "next": "ponderer judges the report"}
  ],
  "in_flight": {"old-action": {"disposition": "let-finish", "reason": "its report is still useful"}},
  "proposals": ["Later possibilities, not scheduled."]
}
```

- `revision` is the run's definition revision in force (`agdev core run revisions <run>`). A plan for any
  other revision is refused (409): WFE's own revision check has already ordered concurrent edits.
- `status`: `active`; `ending` (nothing new is released, in-flight work is awaited); `done` or
  `cancelled` (lists no actions; pending ones are superseded; finished work stays).
- An action is identified by `id`, stable across revisions. `kind: request` asks project work
  through the delegate node `node` of the run (default: the id); `recipient` is that node's target.
  `kind: wake` wakes the plan's run with an instruction.
- `trigger`: `{"at": "<ISO time>"}`, `{"in": "90s|10m|2h|1d"}` (from the hand-over), `{"event":
  "<name>"}` or `{"now": true}`. `after`: action ids (their result is back, or their wake was
  delivered) or event names that must have happened first.
- `awaits` (optional): the reports a next decision depends on, each with an owner and a time to look again
  (*Expected reports and checks*). `expects` stays the free text for the person; an action with only
  `expects` shows its last known fact and is not looked at again.
- `can_wait` (optional, `{why, resume}`): ponderer's word that this piece of long work may wait for
  shorter work, why, and the condition under which it should start. It is carried at the head of the
  child's request, where warden reads it in the coordination view (*Delivery*).
- `run_profile` (optional, a request action only; agdev_core_redesign p12): the execution profile of the child
  this action creates, alone — `agdev core delegate request … --run-profile <name>`. Absent or `null`: the
  child follows its defaults (the task's assignment, the workflow's, the host's). Refused on a `wake` (it
  continues the plan's own run) and on a delegate node to another installation. While the action is
  `scheduled` a revision may set, change or drop it; once claimed it is frozen: a later revision that omits it
  keeps it, and a different value is refused (409) — replacement work with another choice is a new action
  id. The action view shows it.
- `worker` (optional, a request action only; ch-0012 p2): a **hard requirement** that the child this action
  creates runs on that worker of this installation (`agdev core delegate request … --node <worker>`; ids as
  `GET /api/workers` or `agdev core coordinate view` list them). It is not the delegate `node` (a node of the
  plan's graph) and not `run_profile` (the child's model). A soft preference does not belong here: say it in
  the request text, where it binds nobody. It changes nothing about recurring cycles, `--when-free`, priority,
  milestones, profile defaults or WFE's placement policy; WFE stays the authority for placement, admission and
  execution. Refused on a `wake` and on a delegate node to another installation (`placement-peer`). A worker this
  installation does not have is refused (`worker-unknown`); a known worker that is offline or not accepting is
  kept, with a warning: the work waits for it. When the workers cannot be read, a new or changed choice is
  refused (`worker-unverified`, 503) rather than stored unchecked.

  | Action state | `worker` omitted | `worker: "<id>"` | `worker: null` |
  | --- | --- | --- | --- |
  | New request | no requirement | validated and stored | no requirement |
  | The same request, still `scheduled`, in a later revision | the saved choice is kept | validated and replaces it | cleared before the claim |
  | `claiming` or later | the frozen choice is kept | accepted only if it is the original value (409 otherwise) | accepted only if there was none (409 otherwise) |
  | Wake | no requirement | refused (400) | refused (400) |

  A choice belongs to one piece of work: when the kind, the recipient or the delegate node of a constrained
  action changes, the revision is refused (409 `worker-identity`) — give the new piece a new action id and
  supersede or dispose of the old one as usual. The submitted document is recorded unchanged; the action and
  the hand-over's answer carry the effective choice and its origin (`worker_origin`: the revision that set it).
  Old rows and plans without the field are unconstrained; a legacy document's ignored key is never applied
  retroactively. `GET /api/capabilities` lists `action.worker`, so a producer can tell a service that would
  ignore the field.
- Events this service records: `<action>.dispatched`, `.child-created`, `.completed`, `.failed`,
  `.cancelled`, `.judged`, `.delivered` (wake), `report.<action>.<name>`, `plan.<revision>`, and any
  name posted to `/api/events`.

## What a hand-over does

- A listed action that is new is `scheduled`; one still `scheduled` is updated and is now authorized
  by this revision.
- A `scheduled` action the revision no longer lists is `superseded`, with the revision's reason. It
  never gets a run.
- An action already committed to delivery (`claiming`, `dispatched`) is in flight: it is not taken
  back. The revision states what becomes of it under `in_flight`: `let-finish` (default),
  `request-stop` (this service cancels the child through `agdev core delegate cancel`; shown as requested
  until the worker's state confirms it) or `use-partial`. Its result, whenever it arrives, stays
  attached to the revision that authorized it.

## Expected reports and checks (big_long_task p2)

`awaits: [{event, check, from?, for?, why?}]` on a request action:

- `event`: the short name the worker reports a milestone under (it becomes `report.<action>.<event>`), or
  `result` for the child's final result (`<action>.completed`). `from`: the producer (default: the
  recipient). `for`: the action whose decision needs it (default: this one). `why`: one sentence.
- `check`: when to look again if it has not come — `{"in": "5m", "from": "start"}` (default `from`: the
  child's **actual start**, so time spent awaiting admission does not make the worker overdue),
  `"from": "request"`, `"from": "hand-over"`, or `{"at": "<ISO time>"}`. ponderer chooses which waits
  warrant a check and the interval; nothing is checked that the plan did not ask for.

Each expectation is one row (`checks`), bound to the action, the revision and — once requested — the
dispatch receipt, the delegation and the child. Its history (`check_log`) is never deleted.

| A later revision | Effect on the check |
| --- | --- |
| lists the action without `awaits` | retained |
| lists it with `awaits` | replaced: same milestone and time → retained; another time → replaced (history kept); a milestone left out, or `[]` → dropped |
| no longer lists a pending action (superseded), or the task is cancelled, done or its run ended | closed, with the reason |
| no longer lists an action in flight | closed, unless `in_flight.<id>.awaits: "retain"`: then the report is still awaited and shown against the objective of the revision that asked for it |

**The check.** At the agreed time the service first looks again whether the report or a revision arrived
meanwhile. Otherwise it reads the delivery receipts of that milestone, the delegation's facts of that
child and the child's observation (`GET /api/observe`, which carries a hold, the attempts' ends and the
recoveries with their incident), records the finding, the next owner and the next check under the
receipt `check:<run>:<action>:<event>:<n>`, and arranges at most this:

| Evidence | Finding, owner and what is done |
| --- | --- |
| The report is recorded, its delivery to ponderer is outstanding | signaller retries the same receipt; next look in 30 s |
| The child is held `interrupted`/`unknown` | the hold, its cause and the recoveries recorded on the run (incident, recovering run) are shown; owner: recovery — Observer's existing assignment to warden's recovery workflow. Nothing is assigned from here |
| The child is queued or deferred | owner: warden, with the deferral's reconsideration; next look after it |
| The child waits on a question, a person or something external it named | owner: that party |
| The child is working | owner: the worker; next look after the interval (doubling from the third look, at most hourly). From the second look the producer is asked once through its delegation (`agdev core delegate instruct`, read at its next step) |
| The child finished and the milestone is absent | ponderer is told once (receipt `…:<n>:missing`): whether the result covers it, the result is returned for the missing item (`agdev core delegate revise`) or replacement work is planned is its decision |
| The evidence cannot be read | what could not be read and the retry (60 s); after three in a row ponderer is told once |

A check releases nothing. A successor that waits for `report.<action>.<event>` is released only when
that report exists; the check for a milestone is resolved when the report is recorded **and** delivered
to ponderer, the check for `result` when the completion is relayed. When ponderer judges the action's
result, a milestone still missing is closed with that reason.

## Milestones: one identity, one delivery

A milestone is identified by the dispatched action and its name. The first post is recorded (receipt
`report:<run>:<action>:<name>:<hash>`), becomes the event `report.<action>.<name>` and is delivered to
ponderer once. Any further post under that name — the same text or a reworded retry — is recorded as
evidence (`report-repeat`, shown in the view) and is not delivered. A post with `update=1` is a material
correction: it is delivered once, citing the earlier report's receipt and text, and recorded as
`report.<action>.<name>.update-<k>`. The child's final result is not a milestone: it returns by the
ordinary delegation relay, and its wake of ponderer is WFE's.

## Delivery

Every few seconds, for each active plan: an action whose trigger came and whose dependencies are
met is due. Before claiming it the service reads the run from WFE: the run's revision must be the
plan's (otherwise it waits for ponderer's plan of the revision in force), the run must not be held,
ponderer's turn must not be open and nothing it was told may be unread — an instruction not acknowledged, a
child's fact not taken up (it may still change the plan; big_long_task p2: a report that triggers a
successor also wakes ponderer, and its turn opens a few seconds later), and the delegate node must still
be in the graph (otherwise the action is superseded). The claim is one transaction that marks the
action `claiming` under the receipt `signal:<run>:<action>:<revision>`. How long a due action waited
behind an open turn, a newer revision or a hold is recorded on it (`fence`: why, since, until) and shown
apart from the time awaiting admission and the time awaiting the worker.

The task view (ch-0012 p2) keeps placement and progress apart: the action's required worker and the plan
revision that set it; the delegation's recorded worker; the child's requirement at creation (`input.placement`
with its provenance), its current assignment, constraint and moves (WFE's `placement`); and where each attempt
actually ran (the applied `start` decision that admitted that attempt — `attempt.begin` names no worker). The
execution host is shown as a host, never as a worker. Times stay separate: intended, due, claimed, accepted
dispatch, child created, admitted (an applied `start` for a job or an attempt; a standing permission, a refused
or a stale decision admits nothing) and actually started; an admission time that cannot be established is
shown as unknown.

A child that moves its work to another worker (agdev ch-0012 p4) shows WFE's own words for the transfer
(`RunResponse.transfer.progress`, or `lastTransfer` once it closed): source → target, phase and since when, the
last confirmed effect, what it waits for, who moves next and what wakes it; then each event apart — requested,
source ended, source copy verified, a standing permission, assigned, a job admitted, claimed, the destination
attempt began, taken up. The child stays bound as it is (a move never rebinds the delegation), and the action's
required worker, the current assignment and each attempt's worker stay separate. A WFE that does not describe
the transfer (an older release) reads as unknown. A legacy external wait shows its recorded holder and deadline
and that nothing triggers it automatically; no assignment or permission is read as satisfying it. The view only
reads: a phase change wakes no parent (a refusal reaches the parent once, through WFE's needs-person path).

How often a plan is read (idle_cost_watch p2). A pass reads the plan's run and its delegations from WFE,
once each: the pass's decisions share that reading, and delivery reads the delegations again itself to
reconcile its receipt. A plan is passed every `SCHEDULE_TICK` (5 s) while it has something to act on soon:
an action claiming, a scheduled action of the plan in force that waits on an event or a dependency, is held
behind a fence or comes due within a tick, a stop a revision asked for and not yet delivered, a check due
within a tick, a revision not yet passed, or a pass that failed. Otherwise it is passed every
`SCHEDULE_IDLE_READ` (30 s). That bounds how late a fact nobody waits on is seen: a child's result nothing
depends on, a hold or cancellation, the board's `agdev core` facts. Nothing is released on an old reading, because
the claim above reads the run in the same pass. A recurring task's running cycle has its run observed every
`SCHEDULE_IDLE_READ` too (its end is seen within that); a cycle just requested, or incomplete, every pass.

The child's request begins with one line for warden — `[Scheduled work of long task <run>, action <id>
(signaller). May wait for shorter work: <why> Start when: <condition>]` — because the coordination view
shows a queued job's request by its first characters; the full text is repeated in the "Signal context"
paragraph at the end. A short request never passes through here: it keeps its ordinary entry and reaches
warden also while ponderer's turn is open.

- `request`: `agdev core run start <run> <node> --by signaller` (the node waits on signaller until then)
  and `agdev core delegate request <run> <node> --by signaller --receipt <receipt> [--run-profile <name>]
  [--node <worker>]` (the claimed row's `run_profile` and `worker`, each only when set; the graph node stays
  positional): an ordinary delegation of the plan's run. A constrained action first checks that the installed
  `agdev core` takes `--node <worker>`; without it nothing is started and the delivery fails visibly
  (`worker-unsupported`). The child is queued like any job; warden admits it. The child's questions and
  result reach ponderer by the ordinary relay.
- **Which delegation is this action's** (ch-0012 p2): the parent's own history entry `delegation.dispatch`
  under the action's receipt names it (id and UID); the newest delegation on the node is never taken for it.
  Fresh, after a timeout or after a restart, the delegation found is checked for the graph node, the recipient,
  the actor (signaller), the original `worker` and `runProfile` — each including its absence — before the
  action counts as delivered. A read error is retried under the same receipt only; a mismatch or an ambiguous
  match is a conflict: both observations are kept (signal detail, event `<action>.dispatch-conflict`), the
  action is `failed`, ponderer is told once, and nothing is dispatched again or replaced.

  | Evidence | What signaller does |
  | --- | --- |
  | WFE refused the dispatch for good (`node-unknown`, `placement-peer`, `copyless-remote`, …): no dispatch under the receipt | `failed`; ponderer told what was recorded (no child), the node's state (and that signaller started it, if so) and the correction: a new action id |
  | Response lost, acceptance uncertain | the receipt is reconciled before any further effect; the action stays `claiming` and visible |
  | A delegation under the receipt differs (worker, profile, node, recipient, actor), or `placement-conflict` | conflict, as above |
  | Accepted, then refused at delivery (unbound `answer-refused`, e.g. the worker left) | recorded (`<action>.request-refused`), `failed`, no second wake (WFE woke ponderer); correction: dispose, then replacement work under a new action id — signaller dispatches it, ponderer does not also dispatch it |
  | Bound child blocked for now (queued, deferred, held) | the child and its choice stay; the view and the checks name the fact and its owner |

  At the child's first binding its original `input.placement` is checked once against the action's choice
  and this delegation (`<action>.placement-verified` or `.placement-conflict`); a later assignment by
  coordination or the owner never invalidates that proof. The signal's detail keeps the worker and the UID.
- `wake`: `agdev core run instruct <run> --by signaller --receipt <receipt>`.
- A retry (a restart, a refusal while an attempt is open) first looks for the delegation the
  receipt already made; the same receipt never makes a second child.
- A delivery WFE refuses for good marks the action `failed` and tells ponderer by an instruction.

Stopping or cancelling the plan's run supersedes what is still scheduled. Held runs release nothing.

## Recurring tasks (big_long_task p5)

A recurring task outlives any one ponderer run: one task, many cycles, each cycle one `ponderer/long-task`
run. Code: `recurring.py`; pages `/recurring/<id>` (the task) and `/overview` (all of them beside ordinary
work and warden's admission). The tables are additive (`rtasks`, `rtask_cycles`, `rtask_triggers`,
`rtask_log`); the per-run schedule above is unchanged and still holds each cycle's own plan.

| Record | Holds |
| --- | --- |
| task (`rtasks`) | its own id (independent of manifest, conversation and run), title, objective, the person served, lifecycle state (`idle`, `active`, `paused`, `ended`), the manifest **pin** (`<id>@v<N>`, catalog commit and SHA-256 as WFE resolved them at the last claim, who accepted it), the cycle it applies from, the next trigger or the reason it waits (`next`), and who owes the next move (`owner`) |
| cycle (`rtask_cycles`) | its number within the task, the pin it was claimed with, the request body and the receipt `rtask:<task>:c<n>` it was requested under, its cause (which trigger delivery), placement, predecessor run, the ponderer run, the hand-over (outcome, artifact link, proposed next, open question), what is missing when there is none, the last observation of its run |
| trigger deliveries (`rtask_triggers`) | every delivery of a cycle's trigger, with what it did (`claimed cycle n …`, or `already claimed …: nothing new`) |
| log (`rtask_log`) | every operation: created, start, pause, resume, end, follow, free, trigger, claim, requested, handover, handover-missing, cycle-ended, next |

What stays where it was, linked by identity: the cycle's plan in its ponderer run (and its `/task/<run>`
view here, which names the task and cycle), work products with their producing projects, per-action receipts
in `signals`.

**Operations** (`POST /api/recurring…`, each with `by`; the page's buttons call the same):

- `create` `{id, title, objective, manifest, person?, label?}` (`person` is the core's, see *One person*): resolves `manifest` once (`<id>` alone: its
  latest accepted version) and records the pin; the task is `idle` and nothing runs.
- `start` `{note?}`: an idle task (or one waiting for a decision, active or paused) gets its next cycle now. One open
  cycle per task: a start while one is open is refused. On a paused task it is the answer to the decision the task
  waited for (start or end): the task runs again (situation_aware_workflow p2). A paused task without a decision is
  resumed first.
- A decision (`next.kind = decision`) is shown with `opened {seq, at, kind}`: the history entry that opened it (the
  cycle cancelled without a hand-over, or the hand-over that proposed to await it), so a reader (WFE's
  `api/person/requests`) keys it by task, cycle and that entry. The task page shows the decision and its valid
  actions above the controls. `open_run` is the open cycle's run (`<project>/<workflow>/<run>`).
- `pause` `{reason?}`: no further cycle is claimed. A cycle already claimed or running is in flight: the page
  shows it and links its run, whose own controls (stop, cancel, let it finish) decide what becomes of it; the
  observed outcome is shown when it comes. A hand-over that arrives while paused is recorded; its next step is
  kept and applied only after `resume`; a proposal to finish made while paused ends the task at `resume`.
- `profiles` `{profiles: {support?, projects?: {<project>: <profile>}} | null, by}` (ultracheap_task p1): the task's execution
  profiles, also accepted at creation (`profiles`). Each claim freezes them with the cycle (`rtask_cycles.profiles`) and passes them
  with the request as the task's assignment (`agdev core request … --task <id> --profile <support> --profile-for <project>=<profile>`;
  the core's docs/assignments.md): ponderer's run uses `support`, and every run it delegates carries the assignment on, so the
  game project's runs use theirs. A retry under the same receipt sends the same arguments. Project, workflow and installation
  defaults are not touched; null clears them (the workflows' own again) from the next cycle.
- `words` `{words, by, source, receipt}` (expo p1 ex2): a person's words about the task as a whole (not one
  cycle), kept verbatim in `rtask_words`. `receipt` is the sender's id: the same receipt again returns the same
  entry and adds nothing. The answer is the entry with `applies_from`, the number of the next cycle not yet
  claimed. Words do not turn the task on, start or resume it: a paused or stopped task keeps them for its next
  cycle. Refused (409) for an ended task. At `claim`, every entry not yet applied is written into that cycle's
  request body (the stored one, resent unchanged on retry), after the previous cycle's section, under
  `The person's words about this task as a whole (given <when>, by <by>, from <source>):` with the words
  verbatim, then the instruction to ponderer: plan by them where the accepted manifest allows; where they go
  beyond it, do what it allows, draft a new manifest version for the person to accept, and say which in the
  hand-over. The entries are marked applied (`applied_from` = that cycle) in the same transaction. The task view
  carries `words: [{id, words, by, source, receipt, given, applied_from}]` (null until a cycle took them); the
  list view only `words_count`; the task page shows them in a short section.
- `resume`: the open cycle and any trigger that came meanwhile are reconciled on the next tick before work is
  issued.
- `run` `{on, reason?, confirm_finish?}` (big_long_task p8): the task's run/stop flag, set to a value and safe
  to repeat; the owner's dashboard switch calls it. `on: false` = `pause` from `active` (unchanged when paused or
  idle): the cycle in flight finishes under its run's own controls, no new one is issued. `on: true` = `resume`
  from `paused`, `start` from `idle` (the one case that issues at once), unchanged when active: nothing is issued
  by the flip; a next time that has passed is claimed on the next tick, a future time or an event is waited for.
  With a finish proposed while it was off, `on: true` is refused (409, `code: finish-proposed`) unless
  `confirm_finish: true`, since resuming then ends the task. `ended` is refused. The answer is the task view plus
  `changed` and `effect` (one sentence: what the flip did and what comes next). Every view carries
  `run: {on, settable, in_flight, then, finish_proposed}`.
- `end` `{reason?}`: future triggers are suppressed; history and artifact links stay readable. A cycle in
  flight finishes under its run's controls; its hand-over is recorded and nothing follows it.
- **No `adopt`** (expo p1 ex3). A task follows its manifest's latest accepted version: acceptance is the person's act and
  nothing else is asked. At each claim (`_tick`, just before `claim`: once per cycle, never per tick) the task's
  manifest is resolved again by its id alone. When version, catalog commit or sha256 differ from the pin, the cycle is
  claimed on the new pin, the task's pin and `adopted_from` move, and the history gets one line `cycle <n> claimed on
  <id>@v<N> (accepted by <by> at <at>) in place of @v<M>; moved: …`. When WFE cannot be read then, the cycle is claimed
  on the current pin and the history says so (a cycle is never blocked). The task view carries `manifest.accepted_latest
  {ref, version, by, at}` (cached ~60 s per manifest id) and, while it differs from the pin, `manifest.pending`: `v<N>
  accepted, applies from cycle <n>`; the task page shows that sentence.
- `trigger` `{cycle?, event?, receipt?}`: a delivery of a cycle's trigger. The dispatcher itself delivers a
  time trigger once (`trigger:<task>:c<n>:time`).

**The claim** is one transaction, serialized with every operation above: the task is `active`, no cycle is open,
the cycle number is the next one. It writes the cycle with its pin, request body and receipt together and
settles every pending delivery of that cycle's trigger. Then `agdev core request long-task --workspace ponderer
--requester signaller --on-behalf-of <person> --manifest <pin> --receipt rtask:<task>:c<n> [--predecessor <previous run>]`
with the stored body. A lost answer or a restart sends the same body under the same receipt, which finds the
run already made. Independent tasks proceed concurrently; warden admits each run as usual.

**The hand-over.** At the end of a cycle ponderer posts `POST /api/recurring/<task>/cycles/<n>/handover`
(`tools/schedule cycle-end`, which also writes `handover.json` in the run folder): `outcome`, `artifact` (a link
or a list), `next` — `{action: continue, in|at|event|when: free}`, `{action: await, decision, who}` or `{action: finish,
reason}` — and `open_question`, with optional display titles `title` (what the cycle achieved) and
`artifact_title` (the name of the artifact link). The cycle is settled only when its run is terminal: completed with a hand-over →
`ended` and the next step applied (a time or event trigger, a decision owed by a named party, or the task ended
with the reason); completed without one → `incomplete`, showing what is missing and who can give it, kept across
restarts; cancelled without one → the person decides. An interrupted run stays the same cycle during recovery.
**As soon as the cluster is free** is a fourth `continue` form beside `in`, `at` and `event` (exactly one):
`{action: continue, when: free}` (`--next continue --when-free`). The task's `next` is `{kind: free, cycle: n+1, text:
"cycle <n+1> as soon as the cluster is free"}` (pages: 空き次第). Free = in WFE's `observe` no run other than this task's
own cycles (and their long-task children) has a queue job (any admission) or is `executing`, `stopping` or `due`;
interrupted, held and queue-less `not-started` runs are not work, and warden's `coordinate` runs are the admission
itself. Also work in progress, whatever its run's situation: every open cycle (claimed, requested, running,
incomplete) of another recurring task, and a plan held here whose actions are not all settled (an action released
and waiting for signaller, being claimed, or delegated with its child not yet ended: a long-task run
`awaiting-external` before its child is queued). **A free worker is enough** (workflow/new_long_task p3): the task is claimed when some worker is free, not when the whole cluster is. A worker is free when it is available, accepting new runs (its gate) and holds no open attempt outside the coordination and conversation lanes; the work listed below that holds no attempt yet (a queued job, another task's open cycle between attempts, a plan action in flight) is expected to take a worker each, so the task goes only when free workers outnumber that work (`has_free_worker`, from the same WFE reading's `workers`). Free-paced tasks therefore run side by side when workers allow; warden still admits and places each run. **Held only by a person is free** (workflow/new_long_task p2): an open cycle or an unsettled plan action whose run's wait, followed through `delegation:` and `external:<run>` holds, ends at `person:<name>` with no queue job or execution on the way (`wfe.waits_on_person`, cached 15 s; unknown is never free) is not work: it uses no machine, and a review or question left for days must not hold every other task's free wait. A waiting task is claimed only when the cluster was free at two consecutive ticks (the first free observation
is kept in memory and reset when not free); at most one such claim per tick, the task whose last cycle ended earliest
first. Trigger `free` (receipt `trigger:<task>:c<n>:free`); the history line `free` says since when.
The cluster's runs are WFE's `observe?view=work` as one background reader in this service last read it (every 15 s,
fixes/longtask_board p1); a reading older than 90 s, or none, leaves the cluster's state unknown — never free — and
`run.then` says `free wait: cluster state unknown since <time> (<why>)`. Whether a delegated child (or a plan's own
run) has ended is asked of WFE by name (`observe?run=…&terminal=1`, cached 30 s), never inferred from its absence
in the listing. `/api/overview` takes its `work` list from the same reading and never waits on WFE: it carries
`work_at`, `work_age` (seconds) and `work_problem`. Once claimed it is
an ordinary run: warden admits and orders it. `run.then` reads `cycle <n> starts as soon as the cluster is free`. The
request text tells ponderer to propose a time only when the manifest or the work gives a reason to wait, and
`--when-free` when the person asked for the free pace.

The next cycle's request names the previous run, its outcome, artifact, proposed step and open question.

**Display titles** (big_long_task p7 ex1). The owner's dashboard shows each task by a short name and each cycle
by one short line (at most 40 characters, Japanese for this owner): what the cycle does, what it achieved, and the
name of its result link. ponderer gives them with its work: the plan's `title` (the cycle's work) and the
hand-over's `title` and `artifact_title`. A cycle that gave none can be given fallback titles drawn from its
records, `POST /api/recurring/<task>/cycles/<n>/display {work?, result?, artifact?, source, by}` (`source` names
the record they summarise); the task's short name is `POST /api/recurring/<task>/display {name, by}`. The task
view (`/api/recurring/<task>`, `/api/overview`) returns `name` and, per cycle, `titles {work, result, artifact}`:
ponderer's own first, the fallback otherwise. `GET /api/tasks/<run>` returns the plan's `title`.

**Placement.** Cycles are requested on this (the coordinator) installation; its execution workers read the run
folder's `manifest.md`. A delegation to a peer installation does not carry the manifest (P4): a plan of a
manifest-bound run that selects a delegate node with `instance:` is refused at hand-over (422, with the intended
target and the reason, also kept as an event `placement.refused.*` on that run), so the decision returns to
ponderer before anything is dispatched.

**What the page shows**: the objective and adopted version, recent outcomes with artifacts, the open cycle's
worker and action (the ponderer run's own attempt, or the children its plan requested), the latest observed
time, who owes the next move, the next trigger, and which case it is — `working`, `between` cycles, a
`question`, `paused`, an `incident` (recovery, a missing hand-over, a request WFE refused) — and where the time
goes (`trigger`, `coordination`, `worker`, `person`, `recovery`, `handover`). When the run cannot be read, the
last observation and its age are shown.

### The cycle context (situation_aware_workflow p1)

At the claim the cycle freezes `cycle_context` `{task, n, claim: rtask:<task>:c<n>, policy}`, where `policy` is the
pinned version's review policy as WFE returns it (`reviewPolicy` of `GET api/manifests/<id>/versions/<n>?format=json`:
`delegated` | `required` with the manifest's clause and reserved points, or `unspecified`). Every request of the
cycle, retries included, sends it as `agdev core request … --manifest <id>@v<N> --cycle '<json>'`; WFE checks it against the
version and gives it to the cycle's run and every delegation from it (core docs/cycles.md). A pin adopted before the
policy was bound is read afresh at the claim (same version, policy updated). The request text and the claim's log
line say which review applies; the task page shows it per cycle (*Review*). A cycle claimed before this change has
no context and is requested as before.

## One person per installation (expo p1 ex3)

An installation has one person, read from the core (`wfe.the_person()`: `GET <core>/api/person`, until it exists the
latest conversation's `person`; cached ~60 s). A name is never a reason to stop a task. Recurring tasks: `person` comes
from the core (a `person` in the request is kept as `person_given` when it differs); existing tasks show the core's
person with the stored one as `person_given`; `--on-behalf-of` and the request texts use it. `next: await --who <name>`
(and the task's `owner`): a name that is not an agent identity (signaller, ponderer, warden, curator, summoner,
omni-agent, any `…-agent`, any registered project from `/api/services`, `/api/workspaces`) is the person, kept as
`who_given`. `by` of a call that names a person differently is recorded as the person with the given spelling beside it
(`by_given` in the log and words). Agents keep their own identity.

## Notices for a person (expo p1 ex2)

signaller also keeps **notices** a project posts for a person, which pages show (aghangout's top page shows them
as お知らせ). Generic: nothing in them is about any one project. Code: `notices.py`, table `notices` in the same
database (`AGDEV_SERVICE_DATA`). CORS answers are those of every other route.

- `POST /api/notices {id, title, link?, from, by, to?}`: posts or updates the notice `id` (chosen by the poster,
  e.g. `curator:expo:20261205-games`). A notice is for the person (the installation's one): `to` is optional and kept only as given (`given_to`), `from` the posting project, `by` who acts,
  `title` required, `link` an absolute URL. Safe to repeat: the same body again changes nothing and answers
  `changed: false`; a different title or link updates it (`changed: true`); a withdrawn notice posted again is
  active again.
- `POST /api/notices/<id>/withdraw {by, reason?}`: withdraws it (safe to repeat; unknown id: 404).
- `GET /api/notices`: every active notice (a `to` parameter is ignored), newest first (by last update):
  `{notices: [{id, to, given_to, title, link, from, posted, updated, by}]}`; `&all=1` includes withdrawn ones with
  `withdrawn`, `withdrawn_by` (and `withdraw_reason`). 

## Looks (expo p2)

What it is: the person looked at a recurring task as it stood through cycle N, on an occasion (an expo, a demo day). It
answers "through which cycle has the person looked, and since then how many cycles have ended".

What it is not: not an approval of any cycle, not a review, not acceptance of a manifest. It touches nothing else: not
the pace, the words, the manifest or the state; it claims nothing and wakes nothing.

`POST /api/recurring/<id>/looks {through_cycle: <n>, occasion: {label: "<free text>", ref?: "<url or run>"}, by: "<who>", receipt: "<id>", via?: "<service, e.g. curator/expo>"}`
- Kept in `rtask_looks` as `{through_cycle, at, by, occasion, receipt, via}`. A `by` that is not an agent is the core's person
  (as `await --who`; `by_given` keeps the spelling). A history line of kind `look` says it:
  `looked over through cycle N by <by> (<label>)`.
- The same `receipt` twice records once: `{ok: true, duplicate: true, look}`.
- `through_cycle` must be a cycle that exists and has ended, else 422 with why. A look through an earlier cycle than the
  latest look is recorded but does not move `looked` back.
- The task view (`api/recurring/<id>`, each task of `api/recurring` and `api/overview`) carries
  `looked: {through_cycle, at, by, occasion}` (null when never) and `since_looked` (cycles ended after `through_cycle`;
  null when never looked). The task page shows one line (サイクル N まで確認済み（<label>, <date>）・その後 M サイクル, or
  まだ確認されていない).

The per-run record is the core's, not this service's: `lookedOver` on each run (`POST <core>/api/look-over`).

### The runs of a cycle

Each ended cycle in the view carries `runs: ["<project>/<workflow>/<run>", …]`: the cycle's own run first, then every run it
delegated (`GET <core>/api/workspaces/<project>/runs/<workflow>/<run>` → `record.delegations.<d>.child.uid`, without the `#…`).
Read once when the cycle ends (earlier cycles: on the next tick or first view) and kept in `rtask_cycles.runs`; the view
does not read the core per request. An unreadable core leaves `runs` null for that cycle and is retried (at most once a minute).
