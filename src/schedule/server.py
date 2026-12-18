"""Signaller's schedule service: the durable schedule of long-task plans.

ponderer hands over the actionable portion of a plan revision (POST /api/plans); this service keeps
which signal is due, claims it against the plan in force, delivers it through WFE's own dispatch and
receipt path (a delegation of the plan's run, or an instruction that wakes it), and shows what was
intended beside what happened (GET /task/<project>/<workflow>/<run>). It decides nothing about the
plan's content, admission (warden) or results (the working project). Stdlib only."""
import hashlib, json, os, sys, threading, time, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import wfe  # noqa: E402
from store import CHECK_OPEN, IN_FLIGHT, PlanError, Store, due_date, now_iso, parse_time  # noqa: E402
from recurring import Recurring  # noqa: E402
from notices import Notices  # noqa: E402

TRIAL = bool(os.environ.get("AGDEV_SERVICE_TRIAL"))
DATA = os.environ.get("SCHEDULE_DATA") or os.environ.get("AGDEV_SERVICE_DATA") or os.path.expanduser("~/.local/share/signaller-schedule")
S = Store(os.path.join(DATA, "schedule.db"))
PORT = int(os.environ.get("AGDEV_SERVICE_PORT") or os.environ.get("PORT") or 8799)
TICK = float(os.environ.get("SCHEDULE_TICK") or 5)
_core = urlparse(wfe.CORE)
PUBLIC = (os.environ.get("SIGNALLER_URL") or f"http://{_core.hostname or '127.0.0.1'}:{PORT}").rstrip("/")
R = Recurring(S, PUBLIC)
N = Notices(S)


def view_url(run_key):
    return f"{PUBLIC}/task/{run_key}"


def split(run_key):
    p = run_key.split("/")
    return p[0], p[1], p[2]


def snapshot(run_key):
    """What WFE says about the plan's run now."""
    ws, wf, run = split(run_key)
    v = wfe.run_view(ws, wf, run)
    rec = v.get("record")
    if not rec:
        raise wfe.WfeError(f"run {run_key} cannot be read", code="run-unreadable")
    return {
        "record": rec,
        "uid": next((d["uid"].rsplit("/", 1)[0] for d in (rec.get("delegations") or {}).values()), None),
        "revision": wfe.current_revision(rec),
        "nodes": wfe.effective_nodes(rec),
        "node_states": {k: n.get("state") for k, n in rec.get("nodes", {}).items()},
        "cancelled": bool(rec.get("cancelled")),
        "manifest": (rec.get("input") or {}).get("manifest"),
        "state": rec.get("execution", {}).get("state"),
        "attempt": (rec.get("control") or {}).get("attempt"),
        "hold": (rec.get("control") or {}).get("hold"),
        # What ponderer has been told and has not read yet: its turn on it has not begun, and may change the plan.
        "unread": [i.get("id") for i in (rec.get("instructions") or {}).values() if not i.get("ack")],
    }


# ---- delivery ----------------------------------------------------------------------------------

def short(s, n):
    s = " ".join(str(s or "").split())
    return s if len(s) <= n else s[:n - 1].rstrip() + "…"


def schedule_line(run_key, a):
    """The request's first line: what warden reads in the coordination view's request summary (its first characters)."""
    cw = a.get("can_wait")
    return (f"[Scheduled work of long task {run_key}, action {a['id']} (signaller). "
            + (f"May wait for shorter work: {short(cw['why'], 110)} Start when: {short(cw['resume'], 110)}" if cw else "Not marked as able to wait.") + "]")


def request_text(run_key, a, rev):
    trig = a["trigger"]
    intended = trig.get("at") or (f"event {trig['event']}" if "event" in trig else "at once")
    cw = a.get("can_wait")
    awaited = [c for c in S.checks(run_key, a["id"]) if c["name"] != "result" and c["state"] in CHECK_OPEN]
    return (schedule_line(run_key, a) + "\n\n" + a["request"].rstrip() + "\n\n---\n"
            f"Signal context (signaller). This request is action `{a['id']}` of the long task {run_key} (plan {rev}), "
            f"released {now_iso()} (intended: {intended}). ponderer conducts the task and answers your questions through this run's ordinary route.\n"
            + (f"Expected back: {a['expects']}\n" if a.get("expects") else "")
            + (f"Admission (for warden): ponderer says this piece may wait for shorter work — {cw['why']} It should start when: {cw['resume']}\n" if cw else "")
            + "To send a milestone or an early finding before your final result (it neither ends nor pauses your work), write it to a file and post it:\n"
            f"  curl -sS --data-binary @<file> '{PUBLIC}/api/reports?plan={run_key}&action={a['id']}&name=<short-name>'\n"
            + "".join(f"Another participant waits for the milestone `{c['name']}` (post it under exactly that name): {c['why'] or 'the next decision of the plan depends on it'}. "
                      + (f"signaller looks for it at {c['at']}.\n" if c.get("at") else f"signaller looks for it {int(c['interval'])} s after {'your work starts' if c['base'] == 'start' else 'this request'}.\n") for c in awaited)
            + "A milestone is one report under its name: post it once. Posting the same milestone again, reworded or not, is kept as evidence and tells nobody a second time. "
            "Only when you must materially correct a milestone you already posted, post the correction under the same name with `&update=1` added to the address: ponderer is then told once more, with the earlier report cited.\n"
            "Your final result returns through this run's ordinary completion, whatever became of the plan meanwhile; it is not a milestone.\n")


class Conflict(wfe.WfeError):
    """A recorded delegation that is not what this action asked for (ch-0012 p2): never counted, never replaced here."""
    def __init__(self, message, observed):
        super().__init__(message, code="dispatch-conflict", transient=False)
        self.observed = observed


def find_delegation(ws, wf, run, a):
    """The delegation this action's receipt made, by the parent's own record of that dispatch (ch-0012 p2), or None
    when the parent recorded no dispatch under the receipt. Checked against the action: graph node, recipient, actor,
    the original worker and run profile (each including its absence). Raises Conflict on a mismatch or an ambiguous
    match, WfeError (transient) when the records cannot be read; neither ever authorizes another dispatch."""
    hits = wfe.dispatch_of(ws, wf, run, a["receipt"])
    if not hits:
        return None
    ids = sorted({h.get("delegation") for h in hits})
    if len(ids) != 1 or not ids[0]:
        raise Conflict(f"action {a['id']}: receipt {a['receipt']} is recorded on {len(ids)} delegations ({', '.join(map(str, ids))}) of {ws}/{wf}/{run}", {"dispatches": hits})
    h = hits[0]
    d = next((x for x in wfe.delegations(ws, wf, run) if x.get("id") == ids[0]), None)
    if not d:
        raise wfe.WfeError(f"the dispatch {h.get('uid') or ids[0]} under {a['receipt']} is recorded but its delegation is not listed yet", code="unlisted", transient=True)
    tgt = d.get("target") or {}
    got = {"uid": d.get("uid") or h.get("uid"), "node": d.get("node"), "recipient": f"{tgt.get('project')}/{tgt.get('workflow')}" if tgt.get("project") else None,
           "by": (d.get("dispatched") or {}).get("by"), "worker": d.get("worker") or None, "run_profile": d.get("runProfile") or None}
    want = {"node": a["node"], "recipient": a["recipient"], "by": wfe.BY, "worker": a.get("worker") or None, "run_profile": a.get("run_profile") or None}
    bad = [k for k in want if (k != "recipient" or got["recipient"]) and got[k] != want[k]]
    if bad:
        raise Conflict(f"action {a['id']}: delegation {got['uid']} (receipt {a['receipt']}) records " + ", ".join(f"{k} {got[k] or '(none)'}" for k in bad)
                       + ", but the action asks for " + ", ".join(f"{k} {want[k] or '(none)'}" for k in bad)
                       + "; it was not counted as this action's delivery and nothing was dispatched again", {"recorded": got, "asked": want})
    return d


def node_word(snap, node):
    st = snap["node_states"].get(node)
    return f"node {node} is {st or 'not in the graph'}"


def deliver_request(run_key, a, snap):
    ws, wf, run = split(run_key)
    receipt = a["receipt"]
    base = {"recipient": a["recipient"], "node": a["node"], "intended": a["trigger"], **({"run_profile": a["run_profile"]} if a.get("run_profile") else {}),
            **({"worker": a["worker"]} if a.get("worker") else {})}
    S.signal(receipt, run_key, "dispatch", action=a["id"], revision=a["revision"], body=a["request"], detail=base)
    started = False
    try:
        d = find_delegation(ws, wf, run, a)                # an already-issued receipt is reconciled, never repeated
        if not d:
            # ch-0012 p2: a constrained child needs a WFE that honours --node, known before the node is started.
            if a.get("worker") and not wfe.supports_worker():
                raise wfe.WfeError(f"the installed agdev core does not take `delegate request --node <worker>`, so worker {a['worker']} could not be required; "
                                   "nothing was started or dispatched", code="worker-unsupported", transient=False)
            if snap["node_states"].get(a["node"]) != "running":
                wfe.start_node(ws, wf, run, a["node"], receipt + ":start")
                started = True
            wfe.dispatch(ws, wf, run, a["node"], request_text(run_key, a, a["revision"]), receipt, run_profile=a.get("run_profile"), worker=a.get("worker"))
            d = find_delegation(ws, wf, run, a)
        if not d:
            raise wfe.WfeError("the dispatch was accepted but the run records no dispatch under its receipt yet", transient=True)
    except Conflict as e:
        S.signal_done(receipt, "failed", error=str(e), detail={**base, "conflict": e.observed})
        S.set_action(run_key, a["id"], state="failed", error=str(e)[:1500], note="conflict: a recorded delegation differs from the action; both are kept")
        S.emit(run_key, f"{a['id']}.dispatch-conflict", e.observed)
        queue_wake(run_key, f"{receipt}:conflict", a["id"], "delivery-failed",
                   f"Signal `{a['id']}` of your plan ({a['revision']}): WFE records a delegation under its receipt that is not what the action asked for.\n\n{e}\n\n"
                   "What is recorded: the delegation above exists and is kept; signaller did not count it as this action and will not dispatch again or replace it. "
                   f"Yours to decide: inspect it (agdev core delegate show {wf}/{run} <delegation>), then either use it or dispose of it, and give replacement work a new action id with its own choice. View: {view_url(run_key)}")
        return
    except wfe.WfeError as e:
        S.signal_done(receipt, "pending" if e.transient else "failed", error=str(e))
        if e.transient:
            S.set_action(run_key, a["id"], error=str(e)[:600], tries=a["tries"] + 1,
                         note="committed to delivery; WFE did not take it yet or could not be read (the same receipt is reconciled every few seconds; nothing is dispatched twice)")
            return
        S.set_action(run_key, a["id"], state="failed", error=str(e)[:1500])
        st = snap["node_states"].get(a["node"])
        if started:
            try:
                st = snapshot(run_key)["node_states"].get(a["node"])
            except wfe.WfeError:
                st = "running (as signaller started it; not read again)"
        node_note = (f"Node {a['node']} is {st}" + (" (signaller started it for this dispatch; no delegation is bound to it — complete it or put it back to wait in your next revision, or leave it out to remove it)" if started or st == "running" else "") + ".")
        queue_wake(run_key, f"{receipt}:failed", a["id"], "delivery-failed",
                   f"Signal `{a['id']}` of your plan ({a['revision']}) was due and WFE refused its delivery to {a['recipient']}"
                   + (f" on worker {a['worker']}" if a.get("worker") else "") + f":\n\n{e}\n\n"
                   f"Recorded: the run holds no dispatch under receipt {receipt}, so no child exists for it. {node_note} signaller will not try again by itself. "
                   f"Next: correct it with a new action id in a revision (with a valid worker, or without one), or decide the plan goes on without it. View: {view_url(run_key)}")
        return
    at = (d.get("dispatched") or {}).get("at") or now_iso()
    S.set_action(run_key, a["id"], state="dispatched", delegation=d["id"], delivered_at=at, child=d.get("child"), error=None, note=None)
    S.signal_done(receipt, "delivered", detail={**base, "delegation": d.get("uid"), "dispatched": at, "delegation_worker": d.get("worker")})
    S.emit(run_key, f"{a['id']}.dispatched", {"delegation": d["id"], "uid": d.get("uid"), "worker": d.get("worker")}, at)
    for c in S.checks(run_key, a["id"], open_only=True):          # each outstanding check is bound to this dispatch
        S.set_check(run_key, a["id"], c["name"], dispatch=receipt, delegation=d.get("uid") or d["id"], child=d.get("child"))
        if c["base"] == "request":
            S.start_check_clock(run_key, a["id"], c["name"], at)


def deliver_wake(run_key, a):
    receipt = a["receipt"]
    text = (f"Signal `{a['id']}` of your plan ({a['revision']}) is due ({json.dumps(a['trigger'])}).\n\n"
            + (a.get("request") or a.get("next") or "Continue the plan from here.")
            + (f"\n\nExpected: {a['expects']}" if a.get("expects") else "") + f"\n\nView: {view_url(run_key)}")
    S.signal(receipt, run_key, "wake", action=a["id"], revision=a["revision"], body=text, detail={"intended": a["trigger"]})
    if send_instruction(run_key, receipt, text):
        S.set_action(run_key, a["id"], state="delivered", delivered_at=now_iso(), error=None, note=None)
        S.emit(run_key, f"{a['id']}.delivered")
        S.emit(run_key, f"{a['id']}.completed")


def queue_wake(run_key, receipt, action, kind, text, detail=None):
    S.signal(receipt, run_key, kind, action=action, body=text, detail=detail)
    send_instruction(run_key, receipt, text)


def send_instruction(run_key, receipt, text):
    ws, wf, run = split(run_key)
    try:
        wfe.instruct(ws, wf, run, text, receipt)
    except wfe.WfeError as e:
        S.signal_done(receipt, "pending" if e.transient else "failed", error=str(e)[:1000])
        return False
    S.signal_done(receipt, "delivered")
    return True


# ---- the scheduler -----------------------------------------------------------------------------

def satisfied(run_key, acts, name):
    """A dependency: an action id (its result is back, or its wake was delivered) or an event name."""
    if name in acts:
        return S.has_event(run_key, f"{name}.completed")
    return S.has_event(run_key, name)


def sync_in_flight(run_key, snap, acts):
    ws, wf, run = split(run_key)
    flying = [a for a in acts if a.get("delegation") and (a["state"] == "dispatched" or not S.has_event(run_key, f"{a['id']}.judged"))]
    if not flying:
        return
    dels = {d["id"]: d for d in pass_delegations(ws, wf, run)}
    for a in flying:
        d = dels.get(a["delegation"])
        if not d:
            continue
        if d.get("child") and not a.get("child"):
            S.set_action(run_key, a["id"], child=d["child"])
            S.emit(run_key, f"{a['id']}.child-created", d["child"], d["child"].get("created"))
        if d.get("child") and not (S.has_event(run_key, f"{a['id']}.placement-verified") or S.has_event(run_key, f"{a['id']}.placement-conflict")):
            verify_binding(run_key, a, d)
        refused = next((ev for ev in d.get("events", []) if ev.get("type") == "answer-refused" and not d.get("child")), None)
        if refused and a["state"] == "dispatched" and S.emit(run_key, f"{a['id']}.request-refused", {"code": refused.get("code"), "text": (refused.get("text") or "")[:600], "uid": d.get("uid")}):
            # ch-0012 p1/p2: WFE accepted the dispatch, then could not deliver it (e.g. the worker left the configuration).
            # WFE already woke the parent with the refusal; signaller records it and sends no second wake.
            S.set_action(run_key, a["id"], state="failed", note=None,
                         error=f"WFE accepted delegation {d.get('uid')} and then refused its delivery ({refused.get('code') or 'refused'}): {(refused.get('text') or '')[:500]} "
                               "No child exists. ponderer was told by WFE; the correction is: dispose of the delegation, then replacement work under a new action id with its own choice "
                               "(signaller dispatches it; do not also dispatch it yourself).")
            S.close_checks(run_key, a["id"], "WFE refused the delivery of the request; no child exists to report", "signaller")
            continue
        waiting = [c for c in S.checks(run_key, a["id"], open_only=True) if c["state"] == "waiting" and c["base"] == "start"]
        if waiting and d.get("child"):                   # a check counted from the child's actual start: time awaiting admission is not the worker's
            started = child_started(d["child"])
            for c in waiting:
                S.set_check(run_key, a["id"], c["name"], child=d["child"], delegation=d.get("uid") or d["id"])
                if started:
                    S.start_check_clock(run_key, a["id"], c["name"], started)
        last = None                                      # the child's latest terminal fact, as relayed
        for ev in d.get("events", []):
            if ev["type"] in ("completed", "failed", "cancelled"):
                last = ev
                S.emit(run_key, f"{a['id']}.{ev['type']}", {"text": (ev.get("text") or "")[:400]}, (ev.get("child") or {}).get("at"))
        if d.get("disposition"):
            S.emit(run_key, f"{a['id']}.judged", {"kind": d["disposition"]["kind"]}, d["disposition"].get("at"))
        final = None
        if d.get("state") in ("abandoned", "rejected", "orphaned") or (last and last["type"] == "cancelled"):
            final = "stopped"
        elif last and last["type"] == "completed" and d.get("state") != "correcting":
            final = "done"
        if final and final != a["state"]:
            S.set_action(run_key, a["id"], state=final, note=None)
        if final == "stopped":
            S.close_checks(run_key, a["id"], f"the child was {d.get('state') if d.get('state') in ('abandoned', 'rejected', 'orphaned') else 'cancelled'}; nothing more comes from it", "signaller")
        elif d.get("disposition"):                       # ponderer judged the result: a milestone that never came is no longer looked for
            S.close_checks(run_key, a["id"], f"ponderer judged the action's result ({d['disposition']['kind']}) without this report", "ponderer")
        # A stop the revision asked for: delivered once, pending until the worker's state confirms it.
        inf = a.get("in_flight") or {}
        if inf.get("disposition") == "request-stop" and not inf.get("stop") and d.get("child") and not final and a["state"] == "dispatched":
            receipt = f"{a['receipt']}:stop"
            S.signal(receipt, run_key, "stop", action=a["id"], revision=inf.get("by"), body=inf.get("reason"))
            try:
                wfe.cancel_child(ws, wf, run, d["id"], f"plan {inf.get('by')}: {inf.get('reason') or 'the action lost its purpose'}", receipt)
                S.signal_done(receipt, "delivered")
                S.set_action(run_key, a["id"], in_flight={**inf, "stop": {"requested": now_iso(), "receipt": receipt}})
            except wfe.WfeError as e:
                S.signal_done(receipt, "pending" if e.transient else "failed", error=str(e)[:800])
                if not e.transient:
                    S.set_action(run_key, a["id"], in_flight={**inf, "stop": {"failed": now_iso(), "error": str(e)[:400]}})


def verify_binding(run_key, a, d):
    """At the child's first binding (ch-0012 p2): its original `input.placement` is the action's choice, made by this
    delegation (or, without a choice, no requirement). A later assignment does not change this proof. Unreadable: retried."""
    ch = d["child"]
    try:
        rec = wfe.run_view(ch["workspace"], ch["workflow"], ch["run"]).get("record") or {}
    except wfe.WfeError:
        return
    if not rec:
        return
    pl = (rec.get("input") or {}).get("placement") or None
    uid = d.get("uid") or ""
    got = (pl or {}).get("node")
    want = a.get("worker") or None
    ok = (got == want and (not want or uid in str((pl or {}).get("via") or ""))) if want else (not pl or uid not in str(pl.get("via") or ""))
    fact = {"child": f"{ch['workspace']}/{ch['workflow']}/{ch['run']}", "uid": uid, "asked": want, "placement": pl, "executor": rec.get("executor")}
    if ok:
        S.emit(run_key, f"{a['id']}.placement-verified", fact)
        return
    if S.emit(run_key, f"{a['id']}.placement-conflict", fact):
        S.set_action(run_key, a["id"], error=f"the child {fact['child']} was created with requirement {got or '(none)'} but the action asked for {want or '(none)'}; both are kept")
        queue_wake(run_key, f"{a['receipt']}:placement", a["id"], "delivery-failed",
                   f"Signal `{a['id']}` of your plan ({a['revision']}): its child {fact['child']} (delegation {uid}) was created requiring "
                   f"{got or 'no worker'}, but the action asked for {want or 'no worker'}. The child is kept and signaller does nothing else with it. "
                   f"Yours to decide whether it stands, or to dispose of it and plan replacement work under a new action id. View: {view_url(run_key)}")


def child_started(child):
    """When the child's first attempt began (its actual start), or None."""
    try:
        rec = wfe.run_view(child["workspace"], child["workflow"], child["run"]).get("record") or {}
    except wfe.WfeError:
        return None
    return next((h["at"] for h in rec.get("history", []) if h.get("op") == "attempt.begin"), None)


def milestone_signals(run_key, action, name):
    return [s for s in S.signals(run_key) if s["action"] == action and s["kind"] in ("report", "report-update", "report-repeat") and (s.get("detail") or {}).get("name") == name]


def settle_check(run_key, c):
    """Satisfied when the evidence is there: the milestone recorded and delivered to ponderer, or the result relayed."""
    if c["name"] == "result":
        if S.has_event(run_key, c["event"]):
            return S.satisfy_check(run_key, c["action"], c["name"], evidence=c["event"])
        return False
    got = [s for s in milestone_signals(run_key, c["action"], c["name"]) if s["kind"] != "report-repeat" and s["state"] == "delivered"]
    if got:
        return S.satisfy_check(run_key, c["action"], c["name"], at=got[0]["delivered_at"], evidence=got[0]["receipt"])
    return False


def examine(run_key, a, c):
    """What the records say about one missing report, now: {case, finding, owner, next_in, evidence}. Reads only;
    the one effect is a retry of a delivery receipt that already exists."""
    ws, wf, run = split(run_key)
    ev = {"reports": [], "delegation": None, "child": None, "unreadable": []}
    interval = max(c["interval"] or 120, 30)
    again = min(interval * (1 if c["n"] < 2 else 2 ** (c["n"] - 1)), 3600)
    sigs = [s for s in milestone_signals(run_key, a["id"], c["name"]) if s["kind"] != "report-repeat"]
    ev["reports"] = [{"receipt": s["receipt"], "state": s["state"], "recorded": s["created_at"], "error": s.get("error")} for s in sigs]
    owed = [s for s in sigs if s["state"] != "delivered"]
    if owed:                                             # the report is recorded; its delivery is what is missing
        s = owed[0]
        ok = bool(s.get("body")) and send_instruction(run_key, s["receipt"], s["body"])
        if ok:
            return {"case": "delivered-now", "finding": f"the report was recorded at {s['created_at']} and its delivery to ponderer was outstanding; retried under the same receipt and delivered", "owner": "ponderer", "next_in": None, "evidence": ev}
        cur = S.one("SELECT error FROM signals WHERE receipt=?", (s["receipt"],)) or {}
        return {"case": "delivery-outstanding", "finding": f"the report was recorded at {s['created_at']} (receipt {s['receipt']}); its delivery to ponderer is outstanding ({short(cur.get('error') or 'not taken yet', 200)}). signaller retries the same receipt",
                "owner": "signaller", "next_in": 30, "evidence": ev}
    d = None
    try:
        d = next((x for x in pass_delegations(ws, wf, run) if x["id"] == a.get("delegation")), None)
    except wfe.WfeError as e:
        ev["unreadable"].append(f"the delegation facts of {run_key} ({short(e, 160)})")
    child = (d or {}).get("child") or a.get("child")
    obs = None
    if d:
        ev["delegation"] = {"id": d["id"], "state": d.get("state"), "facts": [f"#{e.get('n')} {e['type']}" for e in d.get("events", [])], "not_taken_up": [f"#{e.get('n')} {e['type']}" for e in d.get("events", []) if e.get("wakes") and not e.get("takenUp")],
                            "child_now": ((d.get("childNow") or {}).get("status") or {}).get("text") or (d.get("childNow") or {}).get("situation")}
    if child:
        name = f"{child['workspace']}:{child['workflow']}/{child['run']}"
        try:
            obs = wfe.observe(child["workspace"], child["workflow"], child["run"])
            job = (obs.get("queue") or {}).get("job") or {}
            ev["child"] = {"run": name, "situation": obs.get("situation"), "hold": obs.get("hold"), "waiting": obs.get("waiting"), "progress": obs.get("progress"),
                           "admission": job.get("admission"), "defer_until": job.get("deferUntil"), "reconsider": job.get("reconsider"),
                           "attempts": (obs.get("attempts") or {}).get("count"), "open_attempt": bool((obs.get("attempts") or {}).get("open")),
                           "interruptions": [e for e in (obs.get("attempts") or {}).get("ends", []) if e.get("held")], "recoveries": obs.get("recoveries") or [],
                           "questions": [q for q in (obs.get("inputs") or {}).get("questions", []) if q.get("state") != "answered"]}
        except wfe.WfeError as e:
            ev["unreadable"].append(f"the observation of {name} ({short(e, 160)})")
    if not d and not obs:
        what = "; ".join(ev["unreadable"]) or ("no delegation is recorded for the action yet" if not a.get("delegation") else "the action's delegation is not listed")
        return {"case": "unavailable", "finding": f"could not be read: {what}", "owner": "signaller", "next_in": 60, "evidence": ev}
    ch = ev["child"] or {}
    facts = (d or {}).get("events", [])
    terminal = next((e for e in reversed(facts) if e["type"] in ("completed", "failed", "cancelled")), None)
    sit, hold, wait = ch.get("situation"), ch.get("hold"), ch.get("waiting") or {}
    cname = ch.get("run") or (f"{child['workspace']}:{child['workflow']}/{child['run']}" if child else "the child")
    partial = f" Not readable: {'; '.join(ev['unreadable'])}." if ev["unreadable"] else ""
    if hold and hold.get("handoff"):
        # failure_farming p2: the hold was handed to a person (`agdev core run handoff`): theirs, with what to do.
        ho = hold["handoff"]
        return {"case": "known-question", "owner": str(ho.get("to") or "a person"), "next_in": min(again * 2, 3600),
                "finding": f"{cname} needs a person: {ho.get('to')} — {short(ho.get('needs'), 200)}" + (f" (then: {short(ho.get('then'), 160)})" if ho.get("then") else "")
                           + f"; handed over by {ho.get('by')} at {ho.get('at')}." + partial, "evidence": ev}
    if hold and hold.get("kind") in ("interrupted", "unknown"):
        rec = ch.get("recoveries") or []
        return {"case": "incident", "owner": "recovery (Observer assigns it to the recovery workflow; warden's recovery-agent performs it)",
                "finding": f"{cname} is held ({hold['kind']} since {hold.get('since')}: {short(hold.get('because') or hold.get('reason') or 'its attempt ended without the work recorded', 200)}). "
                           + (f"Recoveries recorded on it so far: {', '.join(str(r.get('incident')) + ' by ' + str(r.get('by')) for r in rec)}." if rec else "No recovery is recorded on it yet: Observer opens the incident and assigns it.") + partial,
                "next_in": max(interval, 120), "evidence": ev}
    if hold:
        return {"case": "stopped", "owner": str(hold.get("by") or "the person who stopped it"), "finding": f"{cname} is stopped by {hold.get('by')} since {hold.get('since')}: {short(hold.get('reason'), 200)}. A stop is lifted by a person." + partial,
                "next_in": again, "evidence": ev}
    if terminal or sit in ("completed", "cancelled"):
        how = terminal["type"] if terminal else sit
        return {"case": "missing", "owner": "ponderer", "next_in": again,
                "finding": f"{cname} has {how} ({((terminal or {}).get('child') or {}).get('at') or 'time not relayed yet'}) and the expected {'result' if c['name'] == 'result' else 'milestone `' + c['name'] + '`'} is absent." + partial, "evidence": ev}
    if ev["delegation"] and ev["delegation"]["not_taken_up"]:
        return {"case": "known-question", "owner": "ponderer", "next_in": again,
                "finding": f"{cname} asked or delivered something that ponderer has not taken up ({', '.join(ev['delegation']['not_taken_up'])}); its work waits for that." + partial, "evidence": ev}
    resp = str(wait.get("responsible") or "")
    if resp == "coordination" or ch.get("admission") in ("awaiting", "deferred"):
        until = ch.get("defer_until")
        nxt = again
        if until:
            try:
                nxt = max(parse_time(until) - time.time() + 30, 30)
            except ValueError:
                pass
        return {"case": "awaiting-admission", "owner": "warden", "next_in": nxt,
                "finding": f"{cname} is queued and {'deferred by warden' + (' until ' + until if until else '') if ch.get('admission') == 'deferred' else 'awaits warden’s admission decision'}: {short(wait.get('reason'), 200)}." + partial, "evidence": ev}
    if resp.startswith("person:") or sit == "awaiting-person":
        who = resp.split(":", 1)[1] if ":" in resp else ", ".join(sorted({str(q.get("to")) for q in ch.get("questions", [])})) or "a person"
        return {"case": "known-question", "owner": who, "next_in": min(again * 2, 3600),
                "finding": f"{cname} waits on a question to {who} ({', '.join(q.get('id', '?') for q in ch.get('questions', [])) or short(wait.get('reason'), 120)}, since {wait.get('since')})." + partial, "evidence": ev}
    if resp.startswith("external:") or sit == "awaiting-external":
        who = resp.split(":", 1)[1] if ":" in resp else "an external party"
        return {"case": "known-question", "owner": who, "next_in": min(again * 2, 3600),
                "finding": f"{cname} waits on something outside it that it named: {who} (since {wait.get('since')})." + partial, "evidence": ev}
    if obs or d:
        prog = ch.get("progress") or {}
        rec = ch.get("recoveries") or []
        worker = f"{a['recipient']} ({cname})"
        return {"case": "active", "owner": worker, "next_in": again,
                "finding": f"{cname} is {sit or ev['delegation']['child_now'] or 'working'}" + (f"; its agent last reported {prog.get('op')} at {prog.get('at')}" if prog else "; nothing reported by its agent yet")
                           + (f"; it was continued by recovery ({', '.join(str(r.get('incident')) + ' by ' + str(r.get('by')) for r in rec)})" if rec else "") + "." + partial, "evidence": ev}
    return {"case": "unavailable", "finding": "could not be read: " + "; ".join(ev["unreadable"]), "owner": "signaller", "next_in": 60, "evidence": ev}


def run_checks(run_key):
    """At the agreed time, look for one missing report: record the finding, the next owner and the next check."""
    for c in S.checks(run_key, open_only=True):
        if settle_check(run_key, c) or c["state"] != "pending" or c["due_at"] is None or c["due_at"] > time.time():
            continue
        a = S.action(run_key, c["action"])
        if not a or a["state"] in ("scheduled", "superseded", "failed"):
            if a and a["state"] != "scheduled":
                S.close_checks(run_key, c["action"], f"the action is {a['state']}; nothing was requested that could report", "signaller", names=[c["name"]])
            continue
        res = examine(run_key, a, c)
        n = c["n"] + 1
        receipt = f"check:{run_key}:{c['action']}:{c['name']}:{n}"
        with S.tx():                                      # recheck: a report or a revision may have arrived while the records were read
            cur = S.check(run_key, c["action"], c["name"])
            if not cur or cur["state"] != "pending" or cur["n"] != c["n"] or cur["due_at"] != c["due_at"] or settle_check(run_key, cur):
                continue
            unreadable = cur["unreadable"] + 1 if res["case"] == "unavailable" else 0
            nxt = time.time() + res["next_in"] if res["next_in"] else time.time() + 30
            S.set_check(run_key, c["action"], c["name"], n=n, last_checked=now_iso(), last_case=res["case"], finding=res["finding"], owner=res["owner"], due_at=nxt, unreadable=unreadable)
            S.log_check(run_key, c["action"], c["name"], "check", n=n, receipt=receipt, planned_at=now_iso(c["due_at"]), revision=cur["revision"], finding=res["finding"], owner=res["owner"],
                        next_at=now_iso(nxt), detail={"case": res["case"], "evidence": res["evidence"], "dispatch": cur.get("dispatch")})
        if res["case"] == "delivered-now":
            settle_check(run_key, S.check(run_key, c["action"], c["name"]))
            continue
        follow_up(run_key, a, S.check(run_key, c["action"], c["name"]), res, receipt)


def follow_up(run_key, a, c, res, receipt):
    """What an overdue check arranges. It releases nothing: only the report itself satisfies the dependency."""
    ws, wf, run = split(run_key)
    what = "result" if c["name"] == "result" else f"milestone `{c['name']}`"
    did = None
    if res["case"] == "missing" and not c.get("escalated") and not (c["name"] == "result"):
        text = (f"Signal check {c['n']} for the {what} of action `{a['id']}` (expected from {c['producer']}, needed for `{c['for_action']}`): {res['finding']}\n\n"
                f"This is about the milestone only; the child's ordinary final result reaches you through its delegation as always. Nothing that waits for `{c['event']}` has been released, and this check releases nothing. "
                "Yours to decide: whether the final result already answers it (then drop the expectation in the next plan: `\"awaits\": []`), whether the producer should add the missing item "
                f"(`agdev core delegate revise` returns the result to the same child), or whether replacement work is planned. View: {view_url(run_key)}")
        queue_wake(run_key, receipt + ":missing", a["id"], "check-escalation", text, detail={"name": c["name"], "case": "missing", "text": res["finding"]})
        did = {"told": "ponderer", "receipt": receipt + ":missing", "at": now_iso()}
        S.set_check(run_key, a["id"], c["name"], escalated=did)
    elif res["case"] == "unavailable" and c["unreadable"] >= 3 and not c.get("escalated"):
        text = (f"Signal check {c['n']} for the {what} of action `{a['id']}`: signaller could not read the evidence three times in a row ({res['finding']}). "
                f"Whether the report is late or lost cannot be told from here; signaller keeps retrying. If the plan cannot wait for that, decide how it goes on. View: {view_url(run_key)}")
        queue_wake(run_key, receipt + ":unreadable", a["id"], "check-escalation", text, detail={"name": c["name"], "case": "unavailable", "text": res["finding"]})
        did = {"told": "ponderer", "receipt": receipt + ":unreadable", "at": now_iso()}
        S.set_check(run_key, a["id"], c["name"], escalated=did)
    elif res["case"] == "active" and c["n"] >= 2 and not c.get("asked") and a.get("delegation") and c["name"] != "result":
        ask = receipt + ":ask"
        text = (f"signaller, for the long task {run_key}: the milestone `{c['name']}` that another participant waits for has not been posted yet (looked {c['n']} times). "
                f"When you have it, post it under exactly that name; if it will not come, say so in the same way. Nothing else changes for your work.")
        S.signal(ask, run_key, "check-ask", action=a["id"], body=text, detail={"name": c["name"], "to": c["producer"], "text": text})
        try:
            wfe.instruct_child(ws, wf, run, a["delegation"], text, ask)
            S.signal_done(ask, "delivered")
            did = {"asked": c["producer"], "receipt": ask, "at": now_iso()}
            S.set_check(run_key, a["id"], c["name"], asked=did)
        except wfe.WfeError as e:
            S.signal_done(ask, "pending" if e.transient else "failed", error=str(e)[:600])
    if did:
        S.log_check(run_key, a["id"], c["name"], "follow-up", n=c["n"], receipt=did["receipt"], finding=("told ponderer: the decision is its own" if did.get("told") else f"asked the producer {did['asked']} through its delegation"), owner=did.get("told") or did.get("asked"), detail=did)


def owed_facts(run_key):
    """Facts of the task's children relayed to its run that wake ponderer and are not taken up yet."""
    ws, wf, run = split(run_key)
    return [f"{d['id']} #{e.get('n')}" for d in pass_delegations(ws, wf, run) for e in d.get("events", []) if e.get("wakes") and not e.get("takenUp")]


_pass = {}


def pass_delegations(ws, wf, run):
    """The run's delegations as read once in this pass (idle_cost_watch p2): the pass's own decisions share one reading;
    dispatch (deliver_request) reads them again itself, so a receipt is reconciled against the current record."""
    key = (ws, wf, run)
    if key not in _pass:
        _pass[key] = wfe.delegations(ws, wf, run)
    return _pass[key]


def tick_plan(p):
    _pass.clear()
    run_key = p["run_key"]
    snap = snapshot(run_key)
    S.set_plan(run_key, wfe={"at": now_iso(), "revision": snap["revision"], "state": snap["state"], "cancelled": snap["cancelled"],
                             "attempt": bool(snap["attempt"]), "hold": (snap["hold"] or {}).get("kind")})
    acts = S.actions(run_key)
    ids = {a["id"] for a in acts}
    sync_in_flight(run_key, snap, acts)
    ended = "cancelled" if snap["cancelled"] else "completed" if snap["state"] == "completed" else None
    if ended:
        for a in acts:
            if a["state"] == "scheduled":
                S.supersede(run_key, a["id"], snap["revision"], f"the task's run is {ended}; nothing more is released for it")
            S.close_checks(run_key, a["id"], f"the task's run is {ended}", "signaller")
        if not any(a["state"] in IN_FLIGHT for a in S.actions(run_key)):
            S.set_plan(run_key, status="cancelled" if ended == "cancelled" else "done")
        return
    run_checks(run_key)
    for a in acts:
        if a["state"] == "claiming":                      # committed before: deliver, or reconcile its receipt
            (deliver_request if a["kind"] == "request" else deliver_wake)(run_key, a, *(([snap]) if a["kind"] == "request" else []))
            continue
        if a["state"] != "scheduled" or a["revision"] != p["revision"]:
            continue
        trig = a["trigger"]
        fired = S.has_event(run_key, trig["event"]) if "event" in trig else (a["due_at"] is not None and a["due_at"] <= time.time())
        waiting_on = [x for x in a["after"] if not satisfied(run_key, ids, x)]
        if not fired or waiting_on:
            note = None if not fired else f"its trigger came; it waits for {', '.join(waiting_on)}"
            if note != a.get("note"):
                S.set_action(run_key, a["id"], note=note)
            continue
        if not a.get("eligible_at"):
            S.set_action(run_key, a["id"], eligible_at=now_iso())
        # Authorization now: the plan in force in WFE is the one this action belongs to.
        hold, why = None, None
        if snap["revision"] != p["revision"]:
            why = "revision"
            hold = f"due, not released: the run is at {snap['revision']} and the schedule holds the plan of {p['revision']}; ponderer hands over the plan of the revision in force"
        elif snap["hold"]:
            why = "held"
            hold = f"due, not released: the task's run is held ({snap['hold'].get('kind')}); released when it is resumed"
        elif snap["attempt"]:
            why = "open-turn"
            hold = "due, not released yet: ponderer's turn on the task is open and may still change the plan; signaller looks again every few seconds and releases it when the turn ends"
        elif snap["unread"] or owed_facts(run_key):
            why = "owed-turn"
            hold = ("due, not released yet: ponderer has been told something it has not taken up (" + ", ".join(snap["unread"] or ["a child's fact"]) + ") and may change the plan from it; "
                    "signaller looks again every few seconds and releases it when that turn has ended")
        elif a["kind"] == "request":
            gn, st = snap["nodes"].get(a["node"]), snap["node_states"].get(a["node"])
            if not gn or gn.get("type") != "delegate" or st in ("completed", "cancelled", "failed"):
                S.supersede(run_key, a["id"], snap["revision"], f"node {a['node']} is {'no longer in the graph' if not gn else st} at {snap['revision']}: the plan in force does not authorize it")
                continue
        fences = (a.get("fence") or [])
        if hold:
            if hold != a.get("note"):
                S.set_action(run_key, a["id"], note=hold)
            if not fences or fences[-1].get("until") or fences[-1]["why"] != why:      # how long it waited behind what, kept apart from admission
                if fences and not fences[-1].get("until"):
                    fences[-1]["until"] = now_iso()
                S.set_action(run_key, a["id"], fence=fences + [{"why": why, "since": now_iso(), "until": None}])
            continue
        if fences and not fences[-1].get("until"):
            fences[-1]["until"] = now_iso()
            S.set_action(run_key, a["id"], fence=fences)
        claimed = S.claim(run_key, a["id"], f"signal:{run_key}:{a['id']}:{a['revision']}")
        if claimed:
            (deliver_request if a["kind"] == "request" else deliver_wake)(run_key, claimed, *(([snap]) if a["kind"] == "request" else []))


# ---- how often a plan is read (idle_cost_watch p2) ---------------------------------------------------
# A pass reads the plan's run and its delegations from WFE. Every TICK while the plan has something to act on
# soon; otherwise every IDLE_READ. "Soon" is anything this service would release or decide on the next pass:
# an action claiming (its receipt reconciled), a scheduled action of the plan in force that waits on an event
# or a dependency (a child's result arrives through the delegations) or whose time comes within a TICK, a stop
# a revision asked for that is not delivered yet, a check due within a TICK, a revision not passed yet, or a
# pass that failed. Dispatch still reads the run itself just before it acts (snapshot, deliver_request), so the
# slower pass never releases on an old reading; it bounds how late a fact nobody waits on is seen: a child's
# result when nothing depends on it, a hold or cancellation, the board's `wfe` facts (≤ IDLE_READ + a pass).
IDLE_READ = float(os.environ.get("SCHEDULE_IDLE_READ") or 30)
_passed = {}                                              # run_key → (time of the last pass that read WFE, revision)


def needs_pass(p, now):
    run_key = p["run_key"]
    last = _passed.get(run_key)
    if not last or now - last[0] >= IDLE_READ or last[1] != p["revision"]:
        return True
    for a in S.actions(run_key):
        if a["state"] == "claiming":
            return True
        if a["state"] == "dispatched" and (a.get("in_flight") or {}).get("disposition") == "request-stop" and not (a.get("in_flight") or {}).get("stop"):
            return True
        if a["state"] == "scheduled" and a["revision"] == p["revision"]:
            if "event" in a["trigger"] or a["after"] or a.get("note") or (a["due_at"] is not None and a["due_at"] <= now + TICK):
                return True
    return any(c["state"] == "pending" and c["due_at"] is not None and c["due_at"] <= now + TICK for c in S.checks(run_key, open_only=True))


def pass_once():
    for sig in S.signals(state="pending"):
        if sig["kind"] in ("report", "report-update", "check-escalation", "delivery-failed", "event") and sig.get("body"):
            send_instruction(sig["run_key"], sig["receipt"], sig["body"])
    for p in S.plans(active_only=True):
        now = time.time()
        if not needs_pass(p, now):
            continue
        _passed.pop(p["run_key"], None)                  # set again only when the pass completes: anything else retries next tick
        try:
            tick_plan(p)
            _passed[p["run_key"]] = (now, p["revision"])
        except wfe.WfeError as e:
            print(f"{now_iso()} {p['run_key']}: {e}", file=sys.stderr, flush=True)
    R.tick()                                              # recurring tasks: claim a due cycle once, settle a finished one


def loop():
    while True:
        try:
            pass_once()
        except Exception:
            traceback.print_exc()
        time.sleep(TICK)


# ---- intake ------------------------------------------------------------------------------------

CAPABILITIES = ["action.worker", "plan.preview", "plan.expect"]   # ch-0012 p2: what a producer may rely on


def read_workers():
    """This installation's workers for a new or changed `worker` (ch-0012 p2); a failed lookup refuses the choice."""
    try:
        return wfe.workers()
    except wfe.WfeError as e:
        raise PlanError(503, f"the installation's workers cannot be read ({e}); a new or changed worker cannot be checked, so nothing was changed. Try again.", code="worker-unverified")


def action_rows(run_key):
    return [{"id": a["id"], "state": a["state"], "due": due_date(a), "trigger": a["trigger"], "node": a["node"], "recipient": a["recipient"],
             "run_profile": a.get("run_profile"), "worker": a.get("worker"), "worker_origin": a.get("worker_origin")} for a in S.actions(run_key)]


def preview_plan(body):
    """POST /api/plans/preview {plan, proposed?: {<node>: {project, workflow, instance?}}}: what a hand-over of `plan` would do,
    checked like the real one against the held schedule and the graph as it would be after the proposed nodes are added.
    Writes nothing. Its `basis` given back as `?expect=` makes the real hand-over refuse a schedule that changed since."""
    if not isinstance(body, dict) or not isinstance(body.get("plan"), dict):
        raise PlanError(400, "the body is {plan: <the plan document>, proposed?: {<node>: {project, workflow, instance?}}}")
    doc, proposed = dict(body["plan"]), body.get("proposed") or {}
    try:
        snap = snapshot(str(doc.get("run", "")))
    except wfe.WfeError as e:
        raise PlanError(502 if e.transient else 404, f"the plan's run cannot be read from WFE: {e}")
    snap = {**snap, "nodes": dict(snap["nodes"]), "node_states": dict(snap["node_states"])}
    graph = []
    for n, v in proposed.items():
        if n not in snap["nodes"]:
            snap["nodes"][n] = {"type": "delegate", **{k: v.get(k) for k in ("project", "workflow", "instance") if v.get(k)}}
            snap["node_states"][n] = "proposed"
            graph.append(n)
    doc["revision"] = snap["revision"]                    # the graph edit gives it the next revision; the contract is checked against this one
    eff = S.preview(doc, snap, workers=read_workers)
    eff["warnings"] = [w for w in eff.get("warnings", []) if "is pending; start it" not in w]   # hand-over starts the nodes it adds
    return {"ok": True, "preview": True, "run": doc["run"], "revision": snap["revision"], "graph_adds": graph, **eff}


def submit_plan(doc, expect=None):
    if not isinstance(doc, dict):
        raise PlanError(400, "the body is the plan document (JSON object); see /help")
    try:
        snap = snapshot(str(doc.get("run", "")))
    except wfe.WfeError as e:
        raise PlanError(502 if e.transient else 404, f"the plan's run cannot be read from WFE: {e}")
    if snap["cancelled"]:
        raise PlanError(409, "the run is cancelled; a cancelled task schedules nothing")
    try:
        effects = S.submit(doc, snap, workers=read_workers, expect=expect)
    except PlanError as e:
        if e.detail.get("placement"):                    # the refused placement stays visible on the task: intended target and reason
            S.emit(doc["run"], f"placement.refused.{int(time.time())}", {"error": e.detail["error"], **e.detail["placement"], "revision": doc.get("revision")})
        raise
    return {"ok": True, "run": doc["run"], "revision": doc["revision"], "view": view_url(doc["run"]), **effects, "actions": action_rows(doc["run"])}


def report(plan, action, name, text, sender=None, update=False):
    if not S.plan(plan):
        raise PlanError(404, f"no plan of {plan} is scheduled here")
    a = S.action(plan, action)
    if not a:
        raise PlanError(404, f"plan {plan} has no action {action}")
    name = (name or "report").strip().lower().replace(" ", "-")[:48]
    text = (text or "").strip()
    if not text:
        raise PlanError(400, "the report is empty: post the finding as the body")
    receipt = f"report:{plan}:{action}:{name}:{hashlib.sha256(text.encode()).hexdigest()[:12]}"
    if S.one("SELECT 1 AS x FROM signals WHERE receipt=?", (receipt,)):
        return {"ok": True, "duplicate": True, "receipt": receipt, "note": "the same text was already recorded under this milestone; nothing new"}
    child = a.get("child") or {}
    who = sender or (f"{child.get('project')}/{child.get('workflow')}/{child.get('run')}" if child else a["recipient"])
    p = S.plan(plan)
    milestone = f"milestone:{a.get('receipt') or plan + ':' + action}:{name}"       # one logical identity per milestone of the dispatched action
    prior = [s for s in milestone_signals(plan, action, name) if s["kind"] != "report-repeat"]
    if prior and not update:                             # a repeat, reworded or not: evidence under the same milestone, one delivery
        S.signal(receipt, plan, "report-repeat", action=action, revision=a["revision"], state="recorded",
                 detail={"name": name, "from": who, "text": text, "milestone": milestone, "same_as": prior[0]["receipt"], "authorized": a["revision"]})
        return {"ok": True, "repeat": True, "receipt": receipt, "milestone": milestone, "delivered_as": prior[0]["receipt"],
                "note": f"milestone `{name}` was already reported ({prior[0]['created_at']}) and ponderer was told then; this post is kept as evidence and tells nobody again. A material correction is posted with &update=1."}
    if prior:                                            # an explicit update: it cites the earlier report and may prompt a fresh decision
        k = len(prior)
        cite = prior[-1]
        body = (f"Signal report `{name}` — UPDATE {k} from {who}, for action `{action}` of your plan (authorized by {a['revision']}), arrived {now_iso()}. "
                f"It corrects the report of {cite['created_at']} (receipt {cite['receipt']}), which said:\n\n> {short((cite.get('detail') or {}).get('text'), 600)}\n\nThe correction:\n\n{text}\n\n"
                "The producer marked this as a material correction of a milestone you were already told of. Decide whether what you decided from the earlier report still stands. "
                f"View: {view_url(plan)}")
        S.emit(plan, f"report.{action}.{name}.update-{k}", {"from": who, "text": text[:400], "cites": cite["receipt"]})
        queue_wake(plan, receipt, action, "report-update", body, detail={"name": name, "from": who, "text": text, "milestone": milestone, "cites": cite["receipt"], "authorized": a["revision"]})
        return {"ok": True, "update": k, "receipt": receipt, "milestone": milestone, "cites": cite["receipt"], "delivered_to": plan}
    stale = "" if a["revision"] == p["revision"] else f" The plan has moved on to {p['revision']} since; this action was authorized by {a['revision']}."
    body = (f"Signal report `{name}` from {who}, for action `{action}` of your plan (authorized by {a['revision']}), arrived {now_iso()} "
            f"while its final result is still outstanding.{stale}\n\n{text}\n\n"
            "This is a report, not the child's result: the delegation still waits and nothing was judged. Decide from it whether the plan stands. "
            "A change of course is a revision of this run (agdev core run adjust, with the reason and this report as evidence) handed to signaller again; "
            "if the person's preference decides it, ask them. "
            f"View: {view_url(plan)}")
    queue_wake(plan, receipt, action, "report", body, detail={"name": name, "from": who, "text": text, "milestone": milestone, "authorized": a["revision"]})
    S.emit(plan, f"report.{action}.{name}", {"from": who, "text": text[:400]})
    c = S.check(plan, action, name)
    if c:
        settle_check(plan, c)
    return {"ok": True, "receipt": receipt, "milestone": milestone, "delivered_to": plan}


# ---- the view ----------------------------------------------------------------------------------

def child_facts(child):
    """Admission and execution of a child, read from its own record: what happened, beside what was intended."""
    out = {"run": f"{child['project']}/{child['workflow']}/{child['run']}", "url": wfe.run_url(child["workspace"], child["workflow"], child["run"]), "created": child.get("created")}
    try:
        view = wfe.run_view(child["workspace"], child["workflow"], child["run"])
        rec = view.get("record") or {}
    except wfe.WfeError as e:
        out["unreadable"] = str(e)[:200]
        return out
    # ch-0012 p2: where it must run and where it is placed now, from WFE's one placement calculation (P1), and the
    # child's original requirement with its provenance. A worker id here is never the execution host.
    pl = view.get("placement") or {}
    ip = (rec.get("input") or {}).get("placement")
    out["placement"] = {"original": ({k: ip.get(k) for k in ("node", "by", "at", "via")} if ip else None),
                        "required": pl.get("required"), "constraint": pl.get("constraint"), "assigned": pl.get("node") or (rec.get("executor") or {}).get("node"),
                        "source": pl.get("source"), "movable": pl.get("movable"), "revision": pl.get("revision"), "uncertain": pl.get("uncertain"),
                        "assignments": [{k: x.get(k) for k in ("node", "previous", "at", "by", "via", "reason")} for x in (pl.get("assignments") or [])]} if (pl or ip) else None
    out["host"] = (rec.get("executor") or {}).get("host")
    begins = [h for h in rec.get("history", []) if h.get("op") == "attempt.begin"]
    ends = [h for h in rec.get("history", []) if h.get("op") == "attempt.end"]
    out.update(attempts=len(begins), first_attempt=begins[0]["at"] if begins else None, last_attempt_end=ends[-1]["at"] if ends else None,
               execution=(rec.get("execution") or {}).get("state"), node=(rec.get("executor") or {}).get("node"),
               cancelled=bool(rec.get("cancelled")), hold=((rec.get("control") or {}).get("hold") or {}).get("kind"),
               open_attempt=bool((rec.get("control") or {}).get("attempt")), updated=rec.get("updated"),
               questions=[{"id": q["id"], "to": q.get("to"), "text": q.get("text", "")[:300], "asked": q.get("asked")} for q in (rec.get("questions") or {}).values() if not q.get("answers") and not q.get("withdrawn")])
    # Interruptions of the child, and who continued it: its own record (the hold an attempt's end derived, run.recover / run.resume).
    inc, hist = [], rec.get("history", [])
    for i, h in enumerate(hist):
        held = ((h.get("change") or {}).get("hold") or [None, None])[1] if h.get("op") == "attempt.end" else None
        if not held:
            continue
        lift = next((x for x in hist[i + 1:] if x.get("op") in ("run.recover", "run.resume")), None)
        inc.append({"at": h["at"], "attempt": h.get("attempt"), "hold": held,
                    "lifted": None if not lift else {"at": lift["at"], "op": lift["op"], "by": lift.get("by"), "incident": lift.get("incident"),
                                                     "agent": (f"{lift['agent'].get('workspace')}:{lift['agent'].get('workflow')}/{lift['agent'].get('run')}" if isinstance(lift.get("agent"), dict) else None),
                                                     "agent_url": (wfe.run_url(lift["agent"].get("workspace"), lift["agent"].get("workflow"), lift["agent"].get("run")) if isinstance(lift.get("agent"), dict) and lift["agent"].get("workspace") else None),
                                                     "reason": (lift.get("reason") or "")[:300]}})
    out["incidents"] = inc
    if out.get("execution") not in ("completed", "cancelled", "failed"):      # whose move the child's wait is, as the observation names it
        try:
            w = wfe.observe(child["workspace"], child["workflow"], child["run"]).get("waiting") or {}
            out["waiting"] = {"responsible": w.get("responsible"), "reason": (w.get("reason") or "")[:300], "since": w.get("since")}
        except wfe.WfeError:
            out["waiting"] = None
    try:
        rc, o, _ = wfe.cli(["coordinate", "decisions", f"{child['workflow']}/{child['run']}", "--workspace", child["workspace"], "--json"], timeout=30)
        ds = json.loads(o).get("decisions", []) if rc == 0 else []
        # ch-0012 p2: state, job and attempt are kept, so a refused, stale or permission-only decision is not read as admission.
        out["admission"] = [{"id": d.get("id"), "at": d["at"], "action": d["action"], "by": d["by"], "worker": d.get("worker"), "reason": d.get("reason"), "until": reconsideration(d.get("reconsider")),
                             "state": d.get("state"), "job": d.get("job"), "attempt": d.get("attempt"), "scope": d.get("scope"),
                             "admits": admits(d)} for d in ds]
    except (wfe.WfeError, ValueError):
        out["admission"] = None
    # Where each attempt actually ran: the applied start decision that admitted that attempt (attempt.begin names no worker).
    by_attempt = {d["attempt"]: d.get("worker") for d in (out.get("admission") or []) if d.get("admits") and d.get("attempt")}
    out["attempt_workers"] = [{"attempt": h.get("attempt"), "at": h["at"], "reason": h.get("reason"), "worker": by_attempt.get(h.get("attempt"))} for h in begins]
    out["first_attempt_worker"] = out["attempt_workers"][0]["worker"] if begins else None
    out["current_attempt_worker"] = out["attempt_workers"][-1]["worker"] if begins and out.get("open_attempt") else None
    # agdev ch-0012 p4: a worker transfer of the child — WFE's own words for it (RunResponse.transfer.progress, or
    # lastTransfer once closed); older or missing API data stays unknown. Read-only: the child stays bound as it is.
    out["transfer"] = transfer_facts(view, rec, out.get("admission"))
    # A legacy external wait: who holds it and its deadline as recorded; nothing triggers it automatically, and no
    # assignment or permission is read as satisfying it.
    out["external_waits"] = [{"node": n, "external": (w.get("on") or {}).get("external"), "holder": w.get("holder"), "deadline": w.get("deadline"), "reason": (w.get("reason") or "")[:200]}
                             for n, x in (rec.get("nodes") or {}).items() for w in [x.get("wait") or {}] if x.get("state") == "waiting" and "external" in (w.get("on") or {})]
    return out


def transfer_facts(view, rec, admission):
    """The child's transfer as WFE presents it, with the distinct events: standing permission, job admission, claim,
    begin and take-up. None when the child has none; {"unknown": …} when the API does not say (an older release)."""
    t = view.get("transfer")
    pr = (t or {}).get("progress") or view.get("lastTransfer")
    hist = rec.get("history") or []
    if not t and not pr:
        if any(h.get("op") == "transfer.request" for h in hist):
            return {"unknown": "the child has a transfer, but this WFE does not describe it (an older release)"}
        return None
    tid = (pr or t or {}).get("id")
    events = []
    for h in hist:
        ch = (h.get("change") or {}).get("transfer")
        if ch and ch[0] == tid:
            kind = {"yielding": "requested", "yielded": "source ended", "uncertain": "source ended uncertain", "published": "source copy verified", "refused": "refused",
                    "assigned": "assigned to the destination" if h.get("op") == "run.assign" else "destination ended before take-up", "launched": "destination attempt began",
                    "taken-up": "taken up", "withdrawn": "withdrawn", "superseded": "retargeted", "cancelled": "cancelled"}.get(ch[2], ch[2])
            events.append({"at": h.get("at"), "seq": h.get("seq"), "kind": kind, "by": h.get("by"), "attempt": h.get("attempt")})
    since = next((e["at"] for e in events if e["kind"] == "requested"), None)
    for d in admission or []:
        if since and str(d.get("at") or "") >= since and d.get("action") == "start" and d.get("state") == "applied":
            kind = "standing permission" if not d.get("job") and not d.get("attempt") else "job admitted" if d.get("job") and not d.get("attempt") else "claimed"
            events.append({"at": d.get("at"), "seq": None, "kind": kind, "by": d.get("by"), "attempt": d.get("attempt"), "worker": d.get("worker"), "decision": d.get("id")})
    events.sort(key=lambda e: str(e.get("at") or ""))
    return {"id": tid, "node": (pr or {}).get("node"), "from": (pr or {}).get("from"), "to": (pr or {}).get("to"), "phase": (pr or {}).get("phase"), "since": (pr or {}).get("since"),
            "open": (pr or {}).get("open"), "confirmed": (pr or {}).get("confirmed"), "blocker": (pr or {}).get("blocker"), "next": (pr or {}).get("next"), "trigger": (pr or {}).get("trigger"),
            "events": events}


def admits(d):
    """A decision that admitted work: an applied start for a job or an attempt. A standing permission (no job, no attempt),
    a refused or a stale decision admits nothing by itself."""
    return d.get("action") == "start" and d.get("state") == "applied" and bool(d.get("job") or d.get("attempt"))


def reconsideration(r):
    """A deferral's recorded reconsideration, in words: the time, the event kinds, or neither."""
    if isinstance(r, str):
        try:
            r = json.loads(r)
        except ValueError:
            return r
    if not r:
        return None
    if isinstance(r, dict):
        return " · ".join(x for x in [f"until {r['until']}" if r.get("until") else None, f"on {', '.join(r['on']) if isinstance(r.get('on'), list) else r.get('on')}" if r.get("on") else None] if x) or json.dumps(r)
    return str(r)


_cache = {}


def task(run_key):
    c = _cache.get(run_key)
    if c and time.time() - c[0] < 4:
        return c[1]
    v = build_task(run_key)
    _cache[run_key] = (time.time(), v)
    return v


def build_task(run_key):
    p = S.plan(run_key)
    if not p:
        raise PlanError(404, f"no plan of {run_key} is scheduled here; ponderer hands one over with POST /api/plans")
    ws, wf, run = split(run_key)
    revs = S.revisions(run_key)
    cur = revs[-1]["doc"] if revs else {}
    acts = S.actions(run_key)
    out = {"run": run_key, "url": wfe.run_url(ws, wf, run), "view": view_url(run_key), "status": p["status"], "revision": p["revision"], "at": now_iso(),
           "objective": cur.get("objective"), "title": cur.get("title"), "first_result": cur.get("first_result"), "producer": cur.get("producer"), "informs": cur.get("informs"),
           "decision": cur.get("decision"), "next_decision": cur.get("next_decision"), "proposals": cur.get("proposals") or [], "problems": []}
    rec, dels = None, []
    try:
        snap = snapshot(run_key)
        rec = snap["record"]
        dels = wfe.delegations(ws, wf, run)
        out["wish"] = wfe.run_file(ws, wf, run, rec.get("input", {}).get("original") or rec.get("input", {}).get("file") or "request.md")
        out["request"] = wfe.run_file(ws, wf, run, rec.get("input", {}).get("file") or "request.md") if rec.get("input", {}).get("original") else None
        out["person"] = rec.get("input", {}).get("author") or rec.get("input", {}).get("onBehalfOf")
        out["wfe"] = {"revision": snap["revision"], "state": snap["state"], "cancelled": snap["cancelled"], "turn_open": bool(snap["attempt"]), "hold": (snap["hold"] or {}).get("kind"),
                      "waiting": rec.get("execution", {}).get("waiting", [])}
    except wfe.WfeError as e:
        out["problems"].append(f"WFE could not be read just now ({e}); what follows is the schedule's last known state")
        out["wfe"] = p.get("wfe")
    dmap = {d["id"]: d for d in dels}
    timeline, rows = [], []
    for a in acts:
        d = dmap.get(a.get("delegation") or "")
        child = (d or {}).get("child") or a.get("child")
        row = {k: a.get(k) for k in ("id", "kind", "node", "recipient", "state", "first_revision", "revision", "trigger", "after", "expects", "next", "note", "error",
                                    "eligible_at", "claimed_at", "delivered_at", "receipt", "superseded", "in_flight", "delegation", "fence", "can_wait", "run_profile",
                                    "worker", "worker_origin")}
        row["checks"] = []
        for c in S.checks(run_key, a["id"]):
            sig = milestone_signals(run_key, a["id"], c["name"])
            row["checks"].append({**{k: c.get(k) for k in ("name", "event", "producer", "for_action", "why", "state", "base", "interval", "at", "base_at", "planned_at", "n", "first_revision", "revision",
                                                           "dispatch", "owner", "finding", "last_case", "last_checked", "satisfied_at", "closed", "asked", "escalated")},
                                  "next_check": now_iso(c["due_at"]) if c.get("due_at") and c["state"] == "pending" else None,
                                  "log": [{k: l.get(k) for k in ("n", "kind", "receipt", "planned_at", "at", "revision", "finding", "owner", "next_at")} | {"case": (l.get("detail") or {}).get("case")} for l in S.check_log(run_key, a["id"], c["name"])],
                                  "reports": [{"receipt": x["receipt"], "kind": x["kind"], "state": x["state"], "at": x["created_at"], "delivered_at": x.get("delivered_at"), "text": ((x.get("detail") or {}).get("text") or "")[:400],
                                               "cites": (x.get("detail") or {}).get("cites")} for x in sig],
                                  "told_ponderer": len([x for x in sig if x["kind"] != "report-repeat" and x["state"] == "delivered"])})
        row["intended"] = due_date(a) or (f"event {a['trigger'].get('event')}" if "event" in a["trigger"] else None)
        row["current"] = a["revision"] == p["revision"] and a["state"] != "superseded"
        if d:
            evs = d.get("events", [])
            row["delegation_state"] = d.get("state")
            row["delegation_uid"] = d.get("uid")
            row["delegation_worker"] = d.get("worker")         # ch-0012 p2: the worker the delegation itself recorded (original choice)
            row["child_status"] = ((d.get("childNow") or {}).get("status") or {}).get("text")
            row["result"] = next(({"at": (e.get("child") or {}).get("at"), "text": e.get("text"), "taken_up": bool(e.get("takenUp"))} for e in reversed(evs) if e["type"] == "completed"), None)
            row["disposition"] = d.get("disposition")
            row["pending_for_ponderer"] = [f"#{e.get('n', i + 1)} {e['type']}" for i, e in enumerate(evs) if e.get("wakes") and not e.get("takenUp")]
            for i, e in enumerate(evs):
                timeline.append({"at": (e.get("child") or {}).get("at"), "who": a["recipient"], "kind": f"child {e['type']}", "action": a["id"], "revision": a["revision"],
                                 "text": (e.get("text") or "")[:500]})
            for n, ans in enumerate(d.get("answers", [])):
                timeline.append({"at": ans.get("at"), "who": "ponderer", "kind": "answer to the child", "action": a["id"], "text": f"{ans.get('question', '')}: {(ans.get('text') or '')[:300]}"})
            if d.get("disposition"):
                timeline.append({"at": d["disposition"].get("at"), "who": "ponderer", "kind": f"result judged {d['disposition']['kind']}", "action": a["id"], "text": (d["disposition"].get("note") or "")[:400]})
        if child:
            row["child"] = child_facts(child)
            c = row["child"]
            timeline.append({"at": child.get("created"), "who": "WFE", "kind": "child created", "action": a["id"], "text": f"{c['run']} (queued for {c.get('node') or 'its node'})", "url": c["url"]})
            for dec in c.get("admission") or []:
                timeline.append({"at": dec["at"], "who": dec["by"], "kind": f"admission: {dec['action']}" + ("" if dec.get("state") in (None, "applied") else f" ({dec['state']})")
                                 + (" — standing permission" if dec["action"] == "start" and dec.get("state") == "applied" and not dec.get("admits") else ""), "action": a["id"], "text": f"{dec.get('worker') or ''} — {dec.get('reason') or ''}"})
            for x in (c.get("placement") or {}).get("assignments") or []:
                timeline.append({"at": x.get("at"), "who": x.get("by"), "kind": f"assigned to {x.get('node')}", "action": a["id"], "text": f"from {x.get('previous') or '?'} ({x.get('via') or ''}): {(x.get('reason') or '')[:300]}"})
            for x in c.get("attempt_workers") or []:
                timeline.append({"at": x["at"], "who": x.get("worker") or "worker (not recorded)", "kind": "work started" if x is c["attempt_workers"][0] else f"attempt ({x.get('reason') or 'again'})",
                                 "action": a["id"], "text": f"attempt {x.get('attempt')} of {c['run']}" + (f" on {x['worker']}" if x.get("worker") else "")})
            for x in c.get("incidents") or []:
                timeline.append({"at": x["at"], "who": c["run"], "kind": f"child held: {x['hold']}", "action": a["id"], "text": f"attempt {x.get('attempt')} ended without the work recorded"})
                if x.get("lifted"):
                    lf = x["lifted"]
                    timeline.append({"at": lf["at"], "who": lf.get("by"), "kind": "child continued" + (" by recovery" if lf["op"] == "run.recover" else ""), "action": a["id"],
                                     "text": (f"incident {lf['incident']}; " if lf.get("incident") else "") + (f"recovery run {lf['agent']}; " if lf.get("agent") else "") + lf.get("reason", ""), "url": lf.get("agent_url")})
            # Three waits, kept apart: behind ponderer's open turn (or a revision), awaiting admission, awaiting the worker.
            start_dec = next((d for d in (c.get("admission") or []) if d.get("admits")), None)   # ch-0012 p2: an admission, not a standing permission
            secs = lambda x, y: round(parse_time(y) - parse_time(x)) if x and y else None
            row["timing"] = {"behind": [{"why": f["why"], "since": f["since"], "until": f.get("until"), "seconds": secs(f["since"], f.get("until"))} for f in (a.get("fence") or [])],
                             "due_to_request": secs(a.get("eligible_at"), a.get("delivered_at")),
                             "awaiting_admission": secs(child.get("created"), (start_dec or {}).get("at")),
                             "awaiting_worker": secs((start_dec or {}).get("at"), c.get("first_attempt")),
                             "request_to_start": secs(a.get("delivered_at"), c.get("first_attempt")),
                             "admitted_at": (start_dec or {}).get("at"), "admitted_by_decision": (start_dec or {}).get("id"),
                             "deferred": [{"at": d["at"], "reason": d.get("reason"), "until": d.get("until"), "by": d.get("by")} for d in (c.get("admission") or []) if d["action"] == "defer"]}
            # What else warden admitted while this piece was queued or running (a short request beside the long task).
            end = c.get("last_attempt_end") if c.get("execution") in ("completed", "cancelled", "failed") else None
            row["meanwhile"] = [{"at": d["at"], "action": d["action"], "run": f"{d.get('workspace')}:{d.get('workflow')}/{d.get('run')}", "worker": d.get("worker"), "reason": d.get("reason"),
                                 "url": wfe.run_url(d.get("workspace"), d.get("workflow"), d.get("run"))}
                                for d in wfe.coordination_decisions(time.time())
                                if d.get("at") and child.get("created") and d["at"] >= child["created"] and (not end or d["at"] <= end)
                                and (d.get("workspace"), d.get("workflow"), d.get("run")) != (child.get("workspace"), child.get("workflow"), child.get("run"))
                                and (d.get("workspace"), d.get("workflow"), d.get("run")) != (ws, wf, run)]
        elif a.get("fence"):
            row["timing"] = {"behind": [{"why": f["why"], "since": f["since"], "until": f.get("until"), "seconds": None} for f in a["fence"]]}
        # What is outstanding, and the last known fact, when the expected result is not there.
        if a["state"] == "dispatched" and not row.get("result"):
            last = max([t for t in [a.get("delivered_at"), (row.get("child") or {}).get("updated")] if t], default=None)
            row["outstanding"] = {"waiting_for": a.get("expects") or "its result", "from": a["recipient"],
                                  "last_known": f"{row.get('child_status') or row.get('delegation_state') or 'requested'} (as of {last})"}
        rows.append(row)
    out["actions"] = rows
    for r in revs:
        doc, eff = r["doc"], r["effects"]
        timeline.append({"at": r["submitted_at"], "who": (doc.get("decision") or {}).get("by") or "ponderer", "kind": f"plan {r['revision']}", "revision": r["revision"],
                         "text": f"{(doc.get('decision') or {}).get('text', '')} — because {(doc.get('decision') or {}).get('reason', '')}",
                         "evidence": (doc.get("decision") or {}).get("evidence"),
                         "effects": {k: eff.get(k) for k in ("scheduled", "updated", "superseded", "in_flight", "checks") if eff.get(k)}})
    for s in S.signals(run_key):
        det = s.get("detail") or {}
        kind = {"report-repeat": f"report `{det.get('name')}` again — kept as evidence, nobody told a second time", "report-update": f"report `{det.get('name')}` UPDATE {s['state']} to ponderer (cites the earlier report)",
                "report": f"report `{det.get('name')}` {s['state']} to ponderer", "check-escalation": f"check: ponderer told ({s['state']})", "check-ask": f"check: producer asked ({s['state']})"}.get(s["kind"], f"signal {s['kind']} {s['state']}")
        timeline.append({"at": (s["created_at"] if s["kind"] == "report-repeat" else s["delivered_at"] or s["created_at"]), "who": det.get("from") if s["kind"].startswith("report") else "signaller", "kind": kind, "action": s["action"], "revision": s["revision"],
                         "text": (det.get("text") or s.get("error") or "")[:500], "receipt": s["receipt"]})
    for l in S.check_log(run_key):
        if l["kind"] in ("check", "satisfied", "closed", "replaced", "set", "planned"):
            word = {"check": f"check {l['n']} ran for `{l['name']}`" + (f" (planned {l['planned_at']})" if l.get("planned_at") else ""), "satisfied": f"wait for `{l['name']}` resolved", "closed": f"check for `{l['name']}` closed",
                    "replaced": f"check for `{l['name']}` replaced", "set": f"expecting `{l['name']}`", "planned": f"check for `{l['name']}` planned {l.get('planned_at')}"}[l["kind"]]
            timeline.append({"at": l["at"], "who": "signaller" if l["kind"] in ("check", "planned", "satisfied") else (l.get("revision") and "ponderer") or "signaller", "kind": word, "action": l["action"], "revision": l.get("revision"),
                             "text": (l.get("finding") or "") + (f" Next owner: {l['owner']}." if l.get("owner") and l["kind"] == "check" else "") + (f" Looks again {l['next_at']}." if l.get("next_at") else ""), "receipt": l.get("receipt")})
    if rec:
        for h in rec.get("history", []):
            op = h.get("op")
            if op == "run.create":
                timeline.append({"at": h["at"], "who": out.get("person") or h.get("by"), "kind": "wish received", "text": "the request as written is kept with the run"})
            elif op == "run.adjust":
                timeline.append({"at": h["at"], "who": h.get("by"), "kind": f"revision {h.get('revision') or ''}".strip(), "text": (h.get("reason") or "")[:500]})
            elif op == "question.ask":
                qd = (rec.get("questions") or {}).get(h.get("question") or "", {})
                timeline.append({"at": h["at"], "who": h.get("by"), "kind": f"question {h.get('question', '')} to {qd.get('to', '')}", "text": (qd.get("text") or h.get("text") or "")[:500]})
            elif op == "question.answer":
                timeline.append({"at": h["at"], "who": h.get("from") or h.get("by"), "kind": f"answer to {h.get('question', '')}", "text": (h.get("text") or "")[:500]})
            elif op in ("run.cancel", "run.stop", "run.resume"):
                timeline.append({"at": h["at"], "who": h.get("by"), "kind": op.replace("run.", "task "), "text": (h.get("reason") or "")[:300]})
            elif op == "node.complete" and h.get("node") in (rec.get("nodes") or {}):
                o = ((rec["nodes"][h["node"]].get("outcome") or {}).get("text") or "")
                timeline.append({"at": h["at"], "who": h.get("by"), "kind": f"node {h['node']} completed", "text": o[:400]})
    out["timeline"] = sorted([t for t in timeline if t.get("at")], key=lambda t: t["at"])
    cyc = R.cycle_of_run(run_key)
    if cyc:
        out["recurring"] = {"task": cyc["task"], "cycle": cyc["n"], "url": R.url(cyc["task"]), "manifest": cyc["manifest"]["ref"], "receipt": cyc["receipt"]}
    out["waits"] = waits(rows)
    out["owes"] = owes(out, rec, rows)
    out["next"] = next_step(out, rows)
    return out


def whose(ch):
    """The child's wait in a word, when the observation names a person, coordination or recovery as responsible."""
    resp = str(((ch or {}).get("waiting") or {}).get("responsible") or "")
    return resp.split(":", 1)[1] if resp.startswith(("person:", "external:")) else "warden" if resp == "coordination" else "recovery (Observer → warden)" if resp == "recovery" else None


def waits(rows):
    """The current waits, each in one line of facts: the expected event, the last fact, the next owner and the time someone looks again."""
    w = []
    for r in rows:
        ch = r.get("child") or {}
        open_checks = [c for c in r.get("checks", []) if c["state"] in CHECK_OPEN]
        for c in open_checks:
            last = c.get("finding") or ((r.get("outstanding") or {}).get("last_known")) or ("not requested yet" if r["state"] in ("scheduled", "claiming") else "requested; the work has not started" if not ch.get("first_attempt") else f"work started {ch['first_attempt']}")
            owner = c.get("owner") or ("signaller (release)" if r["state"] in ("scheduled", "claiming") else "warden (admission)" if not ch.get("first_attempt") else c["producer"])
            w.append({"action": r["id"], "expected": ("the final result" if c["name"] == "result" else f"milestone `{c['name']}`") + f" from {c['producer']}", "for": c.get("for_action"), "why": c.get("why"), "last_fact": last, "as_of": c.get("last_checked"),
                      "owner": owner, "check_at": c.get("next_check") or c.get("at"), "check_rule": None if c.get("next_check") else (f"{int(c['interval'])} s after " + {"start": "the work actually starts", "request": "the request", "hand-over": "the hand-over"}.get(c["base"], c["base"]) if c.get("interval") else None),
                      "checks_run": c["n"], "incident": next((x for x in reversed(ch.get("incidents") or []) if not x.get("lifted")), None), "child_url": ch.get("url")})
        if r["state"] == "dispatched" and not r.get("result") and not open_checks:
            defer = ((r.get("timing") or {}).get("deferred") or [])[-1:] if not ch.get("first_attempt") else []
            w.append({"action": r["id"], "expected": f"{r.get('expects') or 'its result'} from {r['recipient']}", "for": r["id"], "last_fact": (r.get("outstanding") or {}).get("last_known"),
                      "owner": "warden" if defer or (ch and not ch.get("first_attempt")) else whose(ch) or (ch.get("questions") or [{}])[0].get("to") or r["recipient"],
                      "check_at": None,
                      "check_rule": (f"deferred by warden ({defer[0].get('until') or 'looked at again on the next coordination turn'}): {defer[0].get('reason')}" if defer else "no time to look again was set for this wait (text expectation only)"), "checks_run": 0,
                      "incident": next((x for x in reversed(ch.get("incidents") or []) if not x.get("lifted")), None), "child_url": ch.get("url")})
    return w


def owes(out, rec, rows):
    """Who, if anyone, owes the next move — read from the records, never guessed."""
    o = []
    if rec:
        for q in (rec.get("questions") or {}).values():
            if not q.get("answers") and not q.get("withdrawn"):
                o.append({"who": q.get("to") or "the requester", "what": f"an answer to {q['id']} of this task", "text": q.get("text", "")[:600], "since": q.get("asked"), "where": out["url"], "person": True})
    for r in rows:
        for q in (r.get("child") or {}).get("questions", []):
            if q.get("to") and "ponderer" not in str(q.get("to")):
                o.append({"who": q["to"], "what": f"an answer to {q['id']} of {r['child']['run']}", "text": q["text"], "since": q.get("asked"), "where": r["child"]["url"], "person": True})
        if r.get("pending_for_ponderer"):
            o.append({"who": "ponderer", "what": f"to take up {', '.join(r['pending_for_ponderer'])} of {r['id']}", "since": None})
        if r["state"] == "dispatched" and not r.get("pending_for_ponderer") and r.get("delegation_state") in ("working", "dispatching", "correcting"):
            ch = r.get("child") or {}
            adm = ch.get("admission")
            if ch and not ch.get("first_attempt") and not adm:
                o.append({"who": "warden", "what": f"the admission of {ch.get('run')} (queued, no decision yet)", "since": ch.get("created")})
            else:
                o.append({"who": r["recipient"], "what": f"{r.get('expects') or 'the result'} ({r['id']})", "since": r.get("delivered_at")})
        if r["state"] == "dispatched" and r.get("delegation_state") == "result":
            o.append({"who": "ponderer", "what": f"its judgment of the result of {r['id']}", "since": (r.get("result") or {}).get("at")})
        for c in r.get("checks", []):
            if c["state"] == "pending" and c.get("next_check"):
                o.append({"who": "signaller", "what": f"to look again for `{c['name']}` of {r['id']} at {c['next_check']}" + (f" (then {c['owner']} holds the move: {c['last_case']})" if c.get("owner") else ""), "since": c.get("last_checked")})
        if r["state"] in ("scheduled", "claiming") and r.get("eligible_at"):
            o.append({"who": "signaller", "what": f"the release of {r['id']} ({r.get('note') or 'due'})", "since": r["eligible_at"]})
    if (out.get("wfe") or {}).get("turn_open"):
        o.append({"who": "ponderer", "what": "its turn on the task is open now", "since": None})
    return o


def next_step(out, rows):
    if out["status"] in ("done", "cancelled"):
        return {"text": f"The task is {out['status']}. Nothing more is scheduled; finished work stays where it is.", "ended": True}
    sched = [r for r in rows if r["state"] in ("scheduled", "claiming")]
    if sched:
        r = sorted(sched, key=lambda r: r.get("intended") or "9")[0]
        return {"text": f"{r['id']}: {r['recipient']} is asked {('at ' + r['intended']) if r.get('intended') else 'when its trigger comes'}"
                        + (f", after {', '.join(r['after'])}" if r.get("after") else "") + (f" — {r['note']}" if r.get("note") else ""), "action": r["id"]}
    fly = [r for r in rows if r["state"] == "dispatched"]
    if fly:
        return {"text": "; ".join(f"{r['id']}: waiting for {r['recipient']} ({(r.get('outstanding') or {}).get('last_known') or r.get('delegation_state')})" for r in fly)}
    return {"text": "Nothing is scheduled: ponderer decides the next step" + (f" ({out['next_decision']})" if out.get("next_decision") else "") + "."}


_ov = {"at": 0.0, "v": None}


def overview():
    """Recurring tasks side by side, with the ordinary work WFE has queued or running and warden's recorded admission."""
    if _ov["v"] and time.time() - _ov["at"] < 4:
        return _ov["v"]
    tasks = []
    for t in R.tasks():
        try:
            v = R.view(t["id"], S.actions)
        except wfe.WfeError as e:
            v = {"id": t["id"], "title": t["title"], "state": t["state"], "phase": "unknown", "phase_text": f"could not be read: {e}"}
        v.pop("history", None), v.pop("triggers", None)
        for c in v.get("cycles", []):
            c.pop("request", None)
        v["cycles"] = v.get("cycles", [])[-3:]
        tasks.append(v)
    cycle_runs = {r["run"]: (r["task"], r["n"]) for r in S.rows("SELECT task, n, run FROM rtask_cycles WHERE run IS NOT NULL")}
    plan_children = {}
    for p in S.plans():
        for a in S.actions(p["run_key"]):
            ch = a.get("child") or {}
            if ch.get("run"):
                plan_children[f"{ch.get('workspace')}/{ch.get('workflow')}/{ch.get('run')}"] = p["run_key"]
    work, problems = [], []
    # fixes/longtask_board p1 (D11): the work list is the background reader's last reading of WFE, with its age;
    # this answer never waits on WFE.
    obs, work_at, work_err = wfe.WORK.reading()
    work_age = round(time.time() - work_at, 1) if work_at else None
    work_problem = None
    if obs is None:
        work_problem = f"WFE's work has not been read yet{f' ({work_err})' if work_err else ''}"
    elif work_err:
        work_problem = f"the last reading of WFE failed ({work_err}); the work list is {round(work_age)} s old"
    elif work_age is not None and work_age > 60:
        work_problem = f"the work list is {round(work_age)} s old"
    if work_problem:
        problems.append(work_problem)
    try:
        for r in (obs or {}).get("runs", []):
            i = r.get("identity") or {}
            q = (r.get("queue") or {}).get("job") or {}
            sit = r.get("situation")
            if not q and sit not in ("executing", "stopping", "due", "not-started", "interrupted", "unknown"):
                continue
            key = f"{i.get('workspace')}/{i.get('workflow')}/{i.get('run')}"
            via = cycle_runs.get(key)
            parent = plan_children.get(key)
            if not via and parent:
                via = cycle_runs.get(parent)
            proc = r.get("process") or {}
            work.append({"run": key, "url": wfe.run_url(i.get("workspace"), i.get("workflow"), i.get("run")), "situation": sit,
                         "waiting": r.get("waiting"), "worker": proc.get("host") if proc.get("state") in ("launching", "running") else None,
                         "queue": {"state": q.get("state"), "admission": q.get("admission"), "defer_until": q.get("deferUntil"), "reconsider": reconsideration(q.get("reconsider")),
                                   "worker": q.get("worker"), "decision": q.get("decisionId") or q.get("decision")} if q else None,
                         "progress": r.get("progress"), "recurring": {"task": via[0], "cycle": via[1], "url": R.url(via[0])} if via else None,
                         "long_task": parent, "kind": "recurring cycle" if via else "long-task child" if parent else "ordinary"})
    except (KeyError, TypeError, ValueError) as e:
        problems.append(f"WFE's work reading could not be used ({e})")
    decisions = [{"id": d.get("id"), "at": d.get("at"), "action": d.get("action"), "by": d.get("by"), "run": f"{d.get('workspace')}/{d.get('workflow')}/{d.get('run')}",
                  "url": wfe.run_url(d.get("workspace"), d.get("workflow"), d.get("run")), "worker": d.get("worker"), "reason": d.get("reason"),
                  "reconsider": reconsideration(d.get("reconsider")), "state": d.get("state"),
                  "recurring": (lambda v: {"task": v[0], "cycle": v[1]} if v else None)(cycle_runs.get(f"{d.get('workspace')}/{d.get('workflow')}/{d.get('run')}"))}
                 for d in reversed(wfe.coordination_decisions(time.time(), refresh=False)[-20:])]
    v = {"at": now_iso(), "tasks": tasks, "work": work, "decisions": decisions, "problems": problems, "installation": os.environ.get("AGDEV_INSTANCE_ID"),
         "work_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(work_at)) if work_at else None, "work_age": work_age, "work_problem": work_problem}
    _ov.update(at=time.time(), v=v)
    return v


HELP = """signaller schedule service

POST /api/plans[?expect=<basis>]    ponderer hands over the actionable portion of a plan revision (JSON; see src/schedule/README.md)
POST /api/plans/preview {plan, proposed?}   the same checks and effects, written nowhere; returns the basis for ?expect=
GET  /api/capabilities              what this service supports (action.worker, plan.preview, plan.expect)
GET  /api/plans                     plans held here
GET  /api/tasks/<project>/<workflow>/<run>   one task: plan, actions, receipts, WFE facts, timeline, who owes what
GET  /task/<project>/<workflow>/<run>        the same as a page
POST /api/reports?plan=<run>&action=<id>&name=<short-name>   a worker's milestone or early finding (body: the text); wakes the plan's run
POST /api/events?plan=<run>&name=<event>     a named event happened (triggers and dependencies read these)
GET  /health

Recurring tasks (big_long_task p5; src/schedule/README.md *Recurring tasks*):
GET  /recurring/<id>, /api/recurring/<id>      a recurring task: objective, adopted manifest, cycles, live work, who owes the next move
GET  /overview, /api/overview                  recurring tasks side by side with ordinary queued/running work and warden's admission
POST /api/notices {id, title, link?, from, by, to?}   post or update a notice for the person (the installation's one; `to` is kept as given_to only) (safe to repeat: changed false when nothing differs; a withdrawn one posted again is active again)
POST /api/notices/<id>/withdraw {by, reason?, ifRevision?}   withdraw a notice (safe to repeat; the id may be percent-encoded; unknown id 404 notice-absent; a malformed id 400 notice-id; ifRevision: refused 409 notice-changed when it was posted again since)
GET  /api/notices[?all=1]                      every active notice, newest first (all=1 adds withdrawn ones); a `to` parameter is ignored: a notice is for the person
GET  /api/recurring                            all recurring tasks
POST /api/recurring {id, title, objective, manifest: <id>@v<N>, person, label?, by}   create (idle)
POST /api/recurring/<id>/start|pause|resume|end {by, note?|reason?}
POST /api/recurring/<id>/run {on, by, reason?, confirm_finish?}   the run/stop flag, safe to repeat: off lets the cycle in flight finish and issues no new one; on issues the next at its own time (409 finish-proposed unless confirm_finish)
POST /api/recurring/<id>/words {words, by, source, receipt}   a person's words about the task as a whole, kept verbatim; they do not start or resume it; the next claimed cycle's request carries them (answer: the entry with applies_from; 409 for an ended task; the same receipt returns the same entry)
POST /api/recurring/<id>/profiles {profiles: {support?, projects?: {<project>: <profile>}} | null, by}   the task's execution profiles (ultracheap_task p1), from the next claimed cycle: the claim passes them to WFE as the task's assignment (--task --profile --profile-for); a claimed cycle keeps its own
POST /api/recurring/<id>/looks {through_cycle, occasion: {label, ref?}, by, receipt, via?}   the person looked over the task through an ended cycle on an occasion (kept; touches nothing else; the same receipt records once: duplicate true; 422 for a cycle that does not exist or has not ended)
POST /api/recurring/<id>/trigger {cycle?, event?, receipt?, by}   deliver a cycle's trigger (a repeat claims nothing new)
POST /api/recurring/<id>/display {name, by}   the task's short name (big_long_task p7 ex1)
POST /api/recurring/<id>/cycles/<n>/display {work?, result?, artifact?, source, by}   fallback display titles of a cycle
POST /api/recurring/<id>/cycles/<n>/handover {outcome, artifact, title?, artifact_title?, next: {action: continue, in|at|event|when: free} | {action: await, decision, who} | {action: finish, reason}, open_question?, run?, by}
"""


class H(BaseHTTPRequestHandler):
    def _send(self, code, obj=None, body=None, ctype="application/json"):
        data = body if body is not None else json.dumps(obj, ensure_ascii=False, indent=1).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        self._send(204, body=b"")

    def _guard(self, fn):
        try:
            fn()
        except PlanError as e:
            self._send(e.status, e.detail)
        except wfe.WfeError as e:
            self._send(502, {"error": str(e)})
        except Exception as e:  # the service keeps running; the caller is told
            traceback.print_exc()
            self._send(500, {"error": f"{type(e).__name__}: {e}"})

    def do_GET(self):
        u = urlparse(self.path)
        path = unquote(u.path)

        def go():
            if path == "/health":
                return self._send(200, {"ok": True, "trial": TRIAL, "plans": len(S.plans(active_only=True))})
            if path == "/api/capabilities":
                return self._send(200, {"capabilities": CAPABILITIES})
            if path in ("/help", "/api"):
                return self._send(200, body=HELP.encode(), ctype="text/plain")
            if path in ("/", "/index.html"):
                with open(os.path.join(HERE, "index.html"), "rb") as f:
                    return self._send(200, body=f.read(), ctype="text/html")
            if path == "/api/plans":
                return self._send(200, {"plans": [{**p, "view": view_url(p["run_key"])} for p in S.plans()]})
            if path.startswith("/api/tasks/"):
                return self._send(200, task(path[len("/api/tasks/"):].strip("/")))
            if path.startswith("/task/"):
                with open(os.path.join(HERE, "task.html"), "rb") as f:
                    return self._send(200, body=f.read(), ctype="text/html")
            if path == "/api/recurring":
                return self._send(200, {"tasks": [{**{k: v for k, v in R.view(t["id"], S.actions).items() if k not in ("history", "cycles", "triggers", "words")}, "words_count": len(R.words(t["id"]))} for t in R.tasks()]})
            if path.startswith("/api/recurring/"):
                return self._send(200, R.view(path[len("/api/recurring/"):].strip("/"), S.actions))
            if path == "/api/notices":
                qs = {k: v[0] for k, v in parse_qs(u.query).items()}
                return self._send(200, N.list(None, str(qs.get("all") or "").lower() in ("1", "true", "yes")))
            if path == "/api/overview":
                return self._send(200, overview())
            if path.startswith("/recurring/") or path in ("/overview", "/overview/"):
                with open(os.path.join(HERE, "recurring.html" if path.startswith("/recurring/") else "overview.html"), "rb") as f:
                    return self._send(200, body=f.read(), ctype="text/html")
            self._send(404, {"error": "not found; see /help"})
        self._guard(go)

    def do_POST(self):
        u = urlparse(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode("utf-8", errors="replace")

        def by(b):
            who = str(b.get("by") or qs.get("by") or "").strip()
            if not who:
                raise PlanError(400, "by is required: who acts (a person's name, or the agent acting for them)")
            return who[:80]

        def body_json():
            try:
                return json.loads(raw or "{}")
            except ValueError as e:
                raise PlanError(400, f"the body is not JSON: {e}")

        def go():
            if u.path == "/api/plans":
                return self._send(200, submit_plan(body_json(), expect=qs.get("expect")))
            if u.path == "/api/plans/preview":
                return self._send(200, preview_plan(body_json()))
            if u.path == "/api/reports":
                b = body_json() if (self.headers.get("Content-Type") or "").startswith("application/json") else {"text": raw}
                return self._send(200, report(qs.get("plan") or b.get("plan"), qs.get("action") or b.get("action"), qs.get("name") or b.get("name"), b.get("text"), qs.get("from") or b.get("from"),
                                              update=str(qs.get("update") or b.get("update") or "").lower() in ("1", "true", "yes")))
            if u.path == "/api/recurring":
                b = body_json()
                return self._send(200, R.view(R.create(b, by(b))["id"], S.actions))
            parts = u.path.strip("/").split("/")
            if u.path == "/api/notices":
                b = body_json()
                return self._send(200, N.post(b, by(b)))
            if len(parts) == 4 and parts[:2] == ["api", "notices"] and parts[3] == "withdraw":
                # the ID segment is decoded once (a poster may encode `:` as %3A, or send it raw: both are the same notice)
                b = body_json()
                return self._send(200, N.withdraw(unquote(parts[2]), by(b), b.get("reason"), b.get("ifRevision")))
            if len(parts) >= 4 and parts[:2] == ["api", "recurring"]:
                b, tid = body_json(), parts[2]
                if len(parts) == 6 and parts[3] == "cycles" and parts[5] == "handover":
                    try:
                        n = int(parts[4])
                    except ValueError:
                        raise PlanError(400, "the cycle is a number")
                    return self._send(200, R.handover(tid, n, b, by(b)))
                if len(parts) == 6 and parts[3] == "cycles" and parts[5] == "display":
                    try:
                        n = int(parts[4])
                    except ValueError:
                        raise PlanError(400, "the cycle is a number")
                    return self._send(200, R.set_display(tid, n, b, by(b)))
                if len(parts) == 4 and parts[3] == "display":
                    return self._send(200, R.set_display(tid, None, b, by(b)))
                op = parts[3] if len(parts) == 4 else None
                if op == "run":
                    if not isinstance(b.get("on"), bool):
                        raise PlanError(400, "on is required: true (run: the next cycle comes at its own time) or false (stop: the cycle in flight finishes, no new one is issued)")
                    res = R.set_run(tid, b["on"], by(b), b.get("reason") or b.get("note"), confirm_finish=b.get("confirm_finish") is True)
                    _ov.update(at=0.0)
                    return self._send(200, {**R.view(tid, S.actions), "changed": res["changed"], "effect": res["effect"]})
                if op == "words":
                    res = R.give_words(tid, b, by(b))
                    return self._send(200, res)
                if op == "looks":
                    return self._send(200, R.give_look(tid, b, by(b)))
                if op == "profiles":
                    R.set_profiles(tid, b, by(b))
                    return self._send(200, R.view(tid, S.actions))
                if op == "start":
                    R.start(tid, by(b), b.get("note"), b.get("opening"))
                elif op == "pause":
                    R.pause(tid, by(b), b.get("reason"))
                elif op == "resume":
                    R.resume(tid, by(b))
                elif op == "end":
                    R.end(tid, by(b), b.get("reason"), b.get("opening"))
                elif op == "trigger":
                    return self._send(200, R.deliver_trigger(tid, b.get("cycle"), by(b), b.get("receipt"), b.get("event")))
                else:
                    raise PlanError(404, "run | words | looks | profiles | start | pause | resume | end | trigger | cycles/<n>/handover")
                return self._send(200, R.view(tid, S.actions))
            if u.path == "/api/events":
                plan, name = qs.get("plan"), qs.get("name")
                if not plan or not name or not S.plan(plan):
                    raise PlanError(400, "plan=<run> of a scheduled plan and name=<event> are required")
                return self._send(200, {"ok": True, "new": S.emit(plan, name, {"text": raw[:400]} if raw else None)})
            self._send(404, {"error": "not found; see /help"})
        self._guard(go)

    def log_message(self, fmt, *a):
        if "/health" not in (fmt % a):
            sys.stderr.write("%s %s\n" % (now_iso(), fmt % a))


if __name__ == "__main__":
    print(f"schedule service on :{PORT} (public {PUBLIC}), db {DATA}/schedule.db, core {wfe.CORE}", flush=True)
    wfe.WORK.start()
    threading.Thread(target=loop, daemon=True).start()
    ThreadingHTTPServer((os.environ.get("BIND", "0.0.0.0"), PORT), H).serve_forever()
