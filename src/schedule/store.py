"""Durable schedule of long-task plans (SQLite, stdlib only).

The plan of record is the ponderer run and its definition revisions in WFE. This store holds the
actionable portion ponderer handed over for a revision, the state of each action's delivery and
every signal receipt. An action is bound to its run, the plan revision that authorizes it and a
stable id; nothing here decides what a plan should be."""
import hashlib, json, os, re, sqlite3, threading, time
from datetime import datetime, timedelta, timezone

ID = re.compile(r"^[a-z][a-z0-9-]{0,47}$")
RUN_KEY = re.compile(r"^([a-z][a-z0-9-]*)/([a-z][a-z0-9_-]*)/(run-[a-z0-9][a-z0-9_.-]*)$")  # run-NNN or run-<slug>-NNN (update_from_parent p2)
OPEN = ("scheduled", "claiming")            # not delivered yet
CHECK_OPEN = ("waiting", "pending")         # a check that still looks again: its clock not started yet, or its time set
CHECK_BASES = ("start", "request", "hand-over")
NAME = re.compile(r"^[a-z][a-z0-9-]{0,47}$")
PROFILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")   # agdev core's profile-name syntax (agdev_core_redesign p12)
WORKER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")    # a worker id of this installation (ch-0012 p2)
IN_FLIGHT = ("claiming", "dispatched")      # committed to delivery: a revision cannot take it back
DISPOSITIONS = ("let-finish", "request-stop", "use-partial")


def now_iso(t=None):
    return datetime.fromtimestamp(t if t is not None else time.time(), timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_time(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def parse_duration(s):
    m = re.fullmatch(r"\s*(\d+)\s*(s|m|h|d)\s*", str(s))
    if not m:
        raise ValueError(f'"{s}" is not a duration (30s, 10m, 2h, 1d)')
    return int(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]


class PlanError(Exception):
    def __init__(self, status, message, **detail):
        super().__init__(message)
        self.status, self.detail = status, {"error": message, **detail}


class Store:
    def __init__(self, path):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS plans(
          run_key TEXT PRIMARY KEY, workspace TEXT NOT NULL, workflow TEXT NOT NULL, run TEXT NOT NULL,
          uid TEXT, status TEXT NOT NULL DEFAULT 'active', revision TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          wfe TEXT);
        CREATE TABLE IF NOT EXISTS revisions(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, run_key TEXT NOT NULL, revision TEXT NOT NULL, n INTEGER NOT NULL,
          submitted_at TEXT NOT NULL, sha256 TEXT NOT NULL, doc TEXT NOT NULL, effects TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS actions(
          run_key TEXT NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL, node TEXT, recipient TEXT NOT NULL,
          first_revision TEXT NOT NULL, revision TEXT NOT NULL, state TEXT NOT NULL,
          trigger TEXT NOT NULL, due_at REAL, after TEXT NOT NULL, request TEXT, expects TEXT, next TEXT,
          receipt TEXT, claimed_at TEXT, delivered_at TEXT, delegation TEXT, child TEXT,
          superseded TEXT, in_flight TEXT, note TEXT, error TEXT, tries INTEGER NOT NULL DEFAULT 0,
          eligible_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(run_key, id));
        CREATE TABLE IF NOT EXISTS signals(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, receipt TEXT UNIQUE NOT NULL, run_key TEXT NOT NULL, action TEXT,
          kind TEXT NOT NULL, state TEXT NOT NULL, revision TEXT, created_at TEXT NOT NULL, delivered_at TEXT,
          body TEXT, detail TEXT, error TEXT, tries INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS events(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, run_key TEXT NOT NULL, name TEXT NOT NULL, at TEXT NOT NULL, detail TEXT,
          UNIQUE(run_key, name));
        CREATE TABLE IF NOT EXISTS checks(
          run_key TEXT NOT NULL, action TEXT NOT NULL, name TEXT NOT NULL, event TEXT NOT NULL, producer TEXT NOT NULL,
          for_action TEXT, why TEXT, base TEXT NOT NULL, interval REAL, at TEXT, base_at TEXT, due_at REAL, planned_at TEXT,
          state TEXT NOT NULL, n INTEGER NOT NULL DEFAULT 0, first_revision TEXT NOT NULL, revision TEXT NOT NULL,
          dispatch TEXT, delegation TEXT, child TEXT, owner TEXT, finding TEXT, last_case TEXT, last_checked TEXT,
          satisfied_at TEXT, closed TEXT, asked TEXT, escalated TEXT, unreadable INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(run_key, action, name));
        CREATE TABLE IF NOT EXISTS check_log(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, run_key TEXT NOT NULL, action TEXT NOT NULL, name TEXT NOT NULL, n INTEGER,
          kind TEXT NOT NULL, receipt TEXT UNIQUE, planned_at TEXT, at TEXT NOT NULL, revision TEXT, finding TEXT, owner TEXT,
          next_at TEXT, detail TEXT);
        """)
        # p2 columns on a p1 database; run_profile: agdev_core_redesign p12; worker, worker_origin: ch-0012 p2
        # (existing rows start unconstrained: NULL)
        for col in ("fence TEXT", "can_wait TEXT", "run_profile TEXT", "worker TEXT", "worker_origin TEXT"):
            try:
                self.db.execute(f"ALTER TABLE actions ADD COLUMN {col}")
            except sqlite3.OperationalError:
                pass

    # ---- helpers ---------------------------------------------------------------------------
    def tx(self):
        return _Tx(self)

    def rows(self, sql, args=()):
        with self.lock:
            return [dict(r) for r in self.db.execute(sql, args)]

    def one(self, sql, args=()):
        r = self.rows(sql, args)
        return r[0] if r else None

    @staticmethod
    def _j(row, *keys):
        for k in keys:
            if row.get(k) is not None:
                row[k] = json.loads(row[k])
        return row

    def plan(self, run_key):
        return self._j(self.one("SELECT * FROM plans WHERE run_key=?", (run_key,)) or {}, "wfe") or None

    def plans(self, active_only=False):
        return self.rows("SELECT * FROM plans" + (" WHERE status IN ('active','ending')" if active_only else "") + " ORDER BY created_at")

    def actions(self, run_key):
        return [self._j(r, "trigger", "after", "child", "superseded", "in_flight", "fence", "can_wait") for r in
                self.rows("SELECT * FROM actions WHERE run_key=? ORDER BY created_at, id", (run_key,))]

    def action(self, run_key, aid):
        r = self.one("SELECT * FROM actions WHERE run_key=? AND id=?", (run_key, aid))
        return self._j(r, "trigger", "after", "child", "superseded", "in_flight", "fence", "can_wait") if r else None

    def revisions(self, run_key):
        return [self._j(r, "doc", "effects") for r in self.rows("SELECT * FROM revisions WHERE run_key=? ORDER BY seq", (run_key,))]

    def signals(self, run_key=None, state=None):
        sql, a = "SELECT * FROM signals WHERE 1=1", []
        if run_key:
            sql, a = sql + " AND run_key=?", a + [run_key]
        if state:
            sql, a = sql + " AND state=?", a + [state]
        return [self._j(r, "detail") for r in self.rows(sql + " ORDER BY seq", a)]

    def events(self, run_key):
        return [self._j(r, "detail") for r in self.rows("SELECT * FROM events WHERE run_key=? ORDER BY seq", (run_key,))]

    def has_event(self, run_key, name):
        return self.one("SELECT 1 AS x FROM events WHERE run_key=? AND name=?", (run_key, name)) is not None

    def emit(self, run_key, name, detail=None, at=None):
        """A named event happened (once): triggers and dependencies read these."""
        with self.lock:
            cur = self.db.execute("INSERT OR IGNORE INTO events(run_key,name,at,detail) VALUES(?,?,?,?)",
                                  (run_key, name, at or now_iso(), json.dumps(detail) if detail is not None else None))
            return cur.rowcount > 0

    def set_action(self, run_key, aid, **f):
        f["updated_at"] = now_iso()
        for k in ("child", "superseded", "in_flight", "trigger", "after", "fence", "can_wait"):
            if k in f and f[k] is not None and not isinstance(f[k], str):
                f[k] = json.dumps(f[k])
        with self.lock:
            self.db.execute(f"UPDATE actions SET {', '.join(k + '=?' for k in f)} WHERE run_key=? AND id=?", (*f.values(), run_key, aid))

    def set_plan(self, run_key, **f):
        f["updated_at"] = now_iso()
        if "wfe" in f and not isinstance(f["wfe"], str):
            f["wfe"] = json.dumps(f["wfe"])
        with self.lock:
            self.db.execute(f"UPDATE plans SET {', '.join(k + '=?' for k in f)} WHERE run_key=?", (*f.values(), run_key))

    # ---- signals (the receipt log) -----------------------------------------------------------
    def signal(self, receipt, run_key, kind, action=None, revision=None, body=None, detail=None, state="pending"):
        """Record a signal under its receipt; the same receipt again is the same signal."""
        with self.lock:
            self.db.execute("INSERT OR IGNORE INTO signals(receipt,run_key,action,kind,state,revision,created_at,body,detail) VALUES(?,?,?,?,?,?,?,?,?)",
                            (receipt, run_key, action, kind, state, revision, now_iso(), body, json.dumps(detail) if detail is not None else None))
        return self._j(self.one("SELECT * FROM signals WHERE receipt=?", (receipt,)), "detail")

    def signal_done(self, receipt, state="delivered", detail=None, error=None):
        with self.lock:
            self.db.execute("UPDATE signals SET state=?, delivered_at=CASE WHEN ?='delivered' THEN ? ELSE delivered_at END, detail=COALESCE(?,detail), error=?, tries=tries+1 WHERE receipt=?",
                            (state, state, now_iso(), json.dumps(detail) if detail is not None else None, error, receipt))

    # ---- checks: one expected report, its owner and the time to look again -----------------------
    def checks(self, run_key, action=None, open_only=False):
        sql, a = "SELECT * FROM checks WHERE run_key=?", [run_key]
        if action:
            sql, a = sql + " AND action=?", a + [action]
        if open_only:
            sql += " AND state IN ('waiting','pending')"
        return [self._j(r, "closed", "child", "asked", "escalated") for r in self.rows(sql + " ORDER BY created_at, name", a)]

    def check(self, run_key, action, name):
        r = self.one("SELECT * FROM checks WHERE run_key=? AND action=? AND name=?", (run_key, action, name))
        return self._j(r, "closed", "child", "asked", "escalated") if r else None

    def set_check(self, run_key, action, name, **f):
        f["updated_at"] = now_iso()
        for k in ("closed", "child", "asked", "escalated"):
            if k in f and f[k] is not None and not isinstance(f[k], str):
                f[k] = json.dumps(f[k])
        with self.lock:
            self.db.execute(f"UPDATE checks SET {', '.join(k + '=?' for k in f)} WHERE run_key=? AND action=? AND name=?", (*f.values(), run_key, action, name))

    def log_check(self, run_key, action, name, kind, n=None, receipt=None, planned_at=None, revision=None, finding=None, owner=None, next_at=None, detail=None, at=None):
        """One line of a check's history; a receipt makes a repeated write one record. Returns False when it was there."""
        with self.lock:
            cur = self.db.execute("INSERT OR IGNORE INTO check_log(run_key,action,name,n,kind,receipt,planned_at,at,revision,finding,owner,next_at,detail) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                  (run_key, action, name, n, kind, receipt, planned_at, at or now_iso(), revision, finding, owner, next_at, json.dumps(detail) if detail is not None else None))
            return cur.rowcount > 0

    def check_log(self, run_key, action=None, name=None):
        sql, a = "SELECT * FROM check_log WHERE run_key=?", [run_key]
        if action:
            sql, a = sql + " AND action=? AND name=?", a + [action, name]
        return [self._j(r, "detail") for r in self.rows(sql + " ORDER BY seq", a)]

    def close_checks(self, run_key, action, reason, by, names=None):
        """Close the open checks of an action (all, or the named ones); their history stays."""
        closed = []
        with self.tx():
            for c in self.checks(run_key, action, open_only=True):
                if names is not None and c["name"] not in names:
                    continue
                at = now_iso()
                self.set_check(run_key, action, c["name"], state="closed", due_at=None, closed={"at": at, "reason": reason, "by": by})
                self.log_check(run_key, action, c["name"], "closed", n=c["n"], revision=by if re.fullmatch(r"r[0-9]+", str(by)) else None, finding=reason, at=at)
                closed.append(c["name"])
        return closed

    def satisfy_check(self, run_key, action, name, at=None, evidence=None):
        with self.tx():
            c = self.check(run_key, action, name)
            if not c or c["state"] not in CHECK_OPEN:
                return False
            at = at or now_iso()
            late = c["n"] > 0
            finding = (f"the expected event {c['event']} arrived" + (f", after check {c['n']} had run ({c['last_checked']})" if late else ", before any check was needed"))
            self.set_check(run_key, action, name, state="satisfied", due_at=None, satisfied_at=at, finding=finding, owner=None)
            self.log_check(run_key, action, name, "satisfied", n=c["n"], finding=finding, detail={"evidence": evidence, "late": late}, at=at)
            return True

    def start_check_clock(self, run_key, action, name, base_at):
        """The time a check's interval counts from is known now (the child's actual start, or the request)."""
        with self.tx():
            c = self.check(run_key, action, name)
            if not c or c["state"] != "waiting" or c["interval"] is None:
                return False
            due = parse_time(base_at) + c["interval"]
            self.set_check(run_key, action, name, state="pending", base_at=base_at, due_at=due, planned_at=now_iso(due))
            self.log_check(run_key, action, name, "planned", n=0, planned_at=now_iso(due), finding=f"check planned {int(c['interval'])} s after {'the work started' if c['base'] == 'start' else 'the request'} ({base_at})")
            return True

    def _apply_awaits(self, run_key, a, rev, at, submitted, existing_state):
        """Make the action's checks match `a["awaits"]` (None: retain what is there). Returns {set, replaced, retained, dropped}."""
        eff = {"set": [], "replaced": [], "retained": [], "dropped": []}
        have = {c["name"]: c for c in self.checks(run_key, a["id"])}
        if a.get("awaits") is None:
            eff["retained"] = [n for n, c in have.items() if c["state"] in CHECK_OPEN]
            for n in eff["retained"]:
                self.set_check(run_key, a["id"], n, revision=rev)
            return eff
        want = {w["name"]: w for w in a["awaits"]}
        for n, c in have.items():
            if n not in want and c["state"] in CHECK_OPEN:
                self.set_check(run_key, a["id"], n, state="closed", due_at=None, closed={"at": at, "reason": f"plan {rev} no longer expects it", "by": rev})
                self.log_check(run_key, a["id"], n, "closed", n=c["n"], revision=rev, finding=f"dropped: plan {rev} no longer expects it", at=at)
                eff["dropped"].append(n)
        for n, w in want.items():
            c = have.get(n)
            if c and c["state"] == "satisfied":
                continue                                     # the report is there: nothing to look for
            due, state, base_at = None, "waiting", None
            if w.get("at"):
                due, state = parse_time(w["at"]), "pending"
            elif w["base"] == "hand-over":
                due, state, base_at = submitted + w["interval"], "pending", at
            elif c and c.get("base_at") and c["base"] == w["base"]:
                due, state, base_at = max(parse_time(c["base_at"]) + w["interval"], submitted), "pending", c["base_at"]
            fields = dict(event=w["event"], producer=w["producer"], for_action=w.get("for"), why=w.get("why"), base=w["base"], interval=w.get("interval"),
                          at=w.get("at"), base_at=base_at, due_at=due, planned_at=now_iso(due) if due else None, state=state, revision=rev)
            if not c:
                self.db.execute("INSERT INTO checks(run_key,action,name,event,producer,base,state,first_revision,revision,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                (run_key, a["id"], n, w["event"], w["producer"], w["base"], state, rev, rev, at, at))
                self.set_check(run_key, a["id"], n, **fields)
                self.log_check(run_key, a["id"], n, "set", n=0, revision=rev, planned_at=fields["planned_at"], at=at,
                               finding=f"expected from {w['producer']}; look again " + (f"at {w['at']}" if w.get("at") else f"{int(w['interval'])} s after " + {"start": "the work actually starts", "request": "the request", "hand-over": "the hand-over"}[w["base"]]))
                eff["set"].append(n)
            elif c["state"] in CHECK_OPEN and (c["base"], c["interval"], c["at"], c["event"]) == (w["base"], w.get("interval"), w.get("at"), w["event"]):
                self.set_check(run_key, a["id"], n, revision=rev, producer=w["producer"], for_action=w.get("for"), why=w.get("why"))
                eff["retained"].append(n)
            else:                                            # a different time, or a closed expectation taken up again
                self.set_check(run_key, a["id"], n, closed=None, **fields)
                self.log_check(run_key, a["id"], n, "replaced", n=c["n"], revision=rev, planned_at=fields["planned_at"], at=at,
                               finding=f"plan {rev} replaced the time to look again" + (f": {w['at']}" if w.get("at") else f": {int(w['interval'])} s after {w['base']}"))
                eff["replaced"].append(n)
        return eff

    # ---- a plan revision handed over by ponderer ---------------------------------------------------
    def basis(self, run_key):
        """A fingerprint of what a hand-over is decided against (ch-0012 p2): the held plan revision and each action's
        identity, state and worker. A preview returns it; a submission that names it is refused when it changed."""
        p = self.one("SELECT revision, status FROM plans WHERE run_key=?", (run_key,)) or {}
        acts = self.rows("SELECT id, state, kind, node, recipient, worker, revision FROM actions WHERE run_key=? ORDER BY id", (run_key,))
        return hashlib.sha256(json.dumps([p.get("revision"), p.get("status"), acts], sort_keys=True).encode()).hexdigest()[:16]

    def submit(self, doc, wfe_view, submitted=None, workers=None, dry=False, expect=None):
        """Apply the actionable portion of plan revision `doc.revision`.

        ch-0012 p2: `workers()` returns this installation's workers ({id: {state, accepting, ...}}) or raises
        PlanError when they cannot be read; it is asked only for a new or changed `worker`. `dry`: everything is
        checked and computed in the same transaction and rolled back (the preview); nothing is recorded.
        `expect`: the basis a preview returned; a submission is refused when the held plan changed since.

        wfe_view: {uid, revision, nodes, cancelled, state} read from WFE just now. The revision must be
        the run's current one (WFE's revision check already ordered concurrent edits; a plan for another
        revision is stale). Pending actions the new revision does not list are superseded; actions already
        committed to delivery stay in flight and get the disposition the revision states."""
        submitted = submitted or time.time()
        run_key = doc.get("run")
        m = RUN_KEY.match(run_key or "")
        if not m:
            raise PlanError(400, 'run is "<project>/<workflow>/<run-id>"')
        rev = doc.get("revision")
        if not isinstance(rev, str) or not re.fullmatch(r"r[0-9]+", rev):
            raise PlanError(400, 'revision is the run\'s definition revision ("r2"): agdev core run revisions <run>')
        if rev != wfe_view["revision"]:
            raise PlanError(409, f"the plan is for {rev} but the run's current revision is {wfe_view['revision']}; read the run again and hand over the plan of the revision in force", current=wfe_view["revision"])
        status = doc.get("status", "active")
        if status not in ("active", "ending", "done", "cancelled"):
            raise PlanError(400, "status is active | ending | done | cancelled")
        if doc.get("title") is not None and (not isinstance(doc["title"], str) or len(doc["title"].strip()) > 40):
            raise PlanError(400, "title is the plan's work as a short line (at most 40 characters) for the owner's dashboard")
        if not isinstance(doc.get("objective"), str) or not doc["objective"].strip():
            raise PlanError(400, "objective is required: the current objective in a sentence or two")
        dec = doc.get("decision")
        if not isinstance(dec, dict) or not str(dec.get("text", "")).strip() or not str(dec.get("reason", "")).strip():
            raise PlanError(400, "decision is {text, reason, evidence?: [..], by?: ponderer|person, delegation?: <extent of the person's delegation>}")
        acts = doc.get("actions", [])
        if not isinstance(acts, list):
            raise PlanError(400, "actions is a list")
        warnings, seen, clean = [], set(), []
        nodes = wfe_view["nodes"]
        for a in acts:
            if not isinstance(a, dict) or not ID.match(str(a.get("id", ""))):
                raise PlanError(400, "every action has an id ([a-z][a-z0-9-]*), stable across revisions")
            aid = a["id"]
            if aid in seen:
                raise PlanError(400, f"action {aid} is listed twice")
            seen.add(aid)
            kind = a.get("kind", "request")
            if kind not in ("request", "wake"):
                raise PlanError(400, f"action {aid}: kind is request (project work) or wake (wake the plan's run)")
            node = a.get("node", aid if kind == "request" else None)
            recipient = a.get("recipient") or ("ponderer" if kind == "wake" else None)
            if kind == "request":
                gn = nodes.get(node)
                if not gn:
                    raise PlanError(422, f"action {aid}: node \"{node}\" is not in the run's graph at {rev}; add the delegate node with agdev core run adjust first")
                if gn.get("type") != "delegate":
                    raise PlanError(422, f"action {aid}: node \"{node}\" is {gn.get('type')}; project work is requested through a delegate node")
                target = f"{gn.get('project') or m.group(1)}/{gn.get('workflow')}"
                if gn.get("instance") and wfe_view.get("manifest"):   # big_long_task p5: the manifest does not travel over a peer link (P4)
                    mf = wfe_view["manifest"]
                    raise PlanError(422, f"action {aid}: node \"{node}\" delegates to installation {gn['instance']}, but this run is bound to manifest "
                                         f"{mf.get('manifest')}@v{mf.get('version')} and a delegation to a peer installation does not carry it (P4: only the request travels). "
                                         "Nothing was dispatched. Yours to decide: keep this piece on this installation (a delegate node without `instance`), "
                                         "or carry the agreement explicitly in the request text and say so in the decision; the person decides if the manifest reserves it.",
                                    placement={"intended": gn["instance"], "allowed": "this (coordinator) installation", "reason": "manifest-bound work; peer delivery does not carry manifest.md"})
                if recipient and recipient != target:
                    raise PlanError(422, f"action {aid}: recipient {recipient} is not the node's target {target}")
                recipient = target
                if not str(a.get("request", "")).strip():
                    raise PlanError(400, f"action {aid}: request is required — the text the recipient receives, written for someone who knows nothing of this run")
                st = wfe_view["node_states"].get(node)
                if st == "pending":
                    warnings.append(f"action {aid}: node {node} is pending; start it and wait on signaller (agdev core run start, agdev core run wait --holder signaller --external …) before the turn ends, or the run is held with work left ready")
            trig = a.get("trigger") or {"now": True}
            if not isinstance(trig, dict) or len([k for k in ("at", "in", "event", "now") if k in trig]) != 1:
                raise PlanError(400, f"action {aid}: trigger is one of {{at: <ISO time>}}, {{in: 90s|10m|2h}}, {{event: <name>}}, {{now: true}}")
            try:
                if "in" in trig:
                    trig = {"at": now_iso(submitted + parse_duration(trig["in"])), "from": f"in {trig['in']}"}
                due = parse_time(trig["at"]) if "at" in trig else (submitted if "now" in trig else None)
            except ValueError as e:
                raise PlanError(400, f"action {aid}: {e}")
            after = a.get("after", [])
            if not isinstance(after, list) or not all(isinstance(x, str) for x in after):
                raise PlanError(400, f"action {aid}: after is a list of action ids or event names")
            awaits = None
            if "awaits" in a:
                if kind != "request" or not isinstance(a["awaits"], list):
                    raise PlanError(400, f"action {aid}: awaits is a list of expected reports of a request action: [{{event, check: {{in, from}} | {{at}}, from?, for?, why?}}]")
                awaits, names = [], set()
                for w in a["awaits"]:
                    ev = str((w or {}).get("event", "")) if isinstance(w, dict) else ""
                    if not NAME.match(ev):
                        raise PlanError(400, f"action {aid}: awaits.event is the milestone's short name the worker reports under ([a-z][a-z0-9-]*), or \"result\" for its final result")
                    if ev in names:
                        raise PlanError(400, f"action {aid}: awaits lists {ev} twice; one expectation per milestone")
                    names.add(ev)
                    chk = w.get("check")
                    if not isinstance(chk, dict) or len([k for k in ("at", "in") if k in chk]) != 1:
                        raise PlanError(400, f"action {aid}: awaits.{ev}.check is the time to look again: {{in: 5m, from: start | request | hand-over}} or {{at: <ISO time>}}")
                    base = chk.get("from", "start")
                    if base not in CHECK_BASES:
                        raise PlanError(400, f"action {aid}: awaits.{ev}.check.from is start (the child's actual start), request or hand-over")
                    try:
                        interval = float(parse_duration(chk["in"])) if "in" in chk else None
                        at_ = now_iso(parse_time(chk["at"])) if "at" in chk else None
                    except ValueError as e:
                        raise PlanError(400, f"action {aid}: awaits.{ev}.check: {e}")
                    awaits.append(dict(name=ev, event=f"{aid}.completed" if ev == "result" else f"report.{aid}.{ev}", producer=str(w.get("from") or recipient),
                                       base="at" if at_ else base, interval=interval, at=at_, why=w.get("why"), **{"for": w.get("for") or aid}))
            # agdev_core_redesign p12: the execution profile of the child this request action creates, alone.
            # Absent: the defaults (the task's, the workflow's, the host's). Only for a local request action.
            has_rp = "run_profile" in a
            rp = a.get("run_profile")
            if has_rp and rp is not None:
                if kind != "request":
                    raise PlanError(400, f"action {aid}: run_profile belongs to a request action; a wake continues the plan's own run and cannot choose a profile")
                if not isinstance(rp, str) or not PROFILE.match(rp.strip()):
                    raise PlanError(400, f"action {aid}: run_profile is a profile name (agdev core coordinate view --json lists workers[].profiles); omit it to keep the defaults")
                rp = rp.strip()
                if nodes.get(node, {}).get("instance"):
                    raise PlanError(422, f"action {aid}: node \"{node}\" delegates to installation {nodes[node]['instance']}; a delegation to another installation carries no run profile. Omit run_profile.")
            # ch-0012 p2: the worker the child must run on, alone (a hard requirement; not the graph node, not the profile).
            has_w = "worker" in a
            w = a.get("worker")
            if has_w and kind != "request":
                raise PlanError(400, f"action {aid}: worker belongs to a request action; a wake continues the plan's own run and cannot require a worker", code="worker-wake")
            if has_w and w is not None:
                if not isinstance(w, str) or not WORKER.match(w.strip()):
                    raise PlanError(400, f"action {aid}: worker is a worker id of this installation (GET /api/workers of the core, or agdev core coordinate view); "
                                         "null clears a choice while the action is scheduled; omit it to keep what is saved", code="worker-malformed")
                w = w.strip()
                if nodes.get(node, {}).get("instance"):
                    raise PlanError(422, f"action {aid}: node \"{node}\" delegates to installation {nodes[node]['instance']}; a worker of this installation cannot be "
                                         "required there and the peer contract cannot carry it. Omit worker (the peer places its run).", code="placement-peer")
            cw = a.get("can_wait")
            if cw is not None and not (isinstance(cw, dict) and str(cw.get("why", "")).strip() and str(cw.get("resume", "")).strip()):
                raise PlanError(400, f"action {aid}: can_wait is {{why: <why this piece may wait for shorter work>, resume: <the condition under which it should start>}}")
            clean.append(dict(id=aid, kind=kind, node=node, recipient=recipient, trigger=trig, due_at=due, after=after,
                              request=a.get("request"), expects=a.get("expects"), next=a.get("next"), awaits=awaits, can_wait=cw,
                              has_run_profile=has_rp, run_profile=rp, has_worker=has_w, worker=w))
        inflight_doc = doc.get("in_flight", {}) or {}
        for k, v in inflight_doc.items():
            if not isinstance(v, dict) or v.get("disposition") not in DISPOSITIONS or v.get("awaits", "close") not in ("retain", "close"):
                raise PlanError(400, f"in_flight.{k}: {{disposition: {' | '.join(DISPOSITIONS)}, reason, awaits?: retain | close}}")
        at = now_iso(submitted)
        text = json.dumps(doc, ensure_ascii=False, sort_keys=True)
        effects = {"scheduled": [], "kept": [], "updated": [], "superseded": [], "in_flight": [], "checks": [], "warnings": warnings, "workers": []}
        known = {}

        def resolve(aid, w):
            """A new or changed worker: unknown is refused; known but unavailable is kept with a warning."""
            if "v" not in known:
                if workers is None:
                    raise PlanError(503, f"action {aid}: the installation's workers cannot be read here, so worker {w} cannot be checked; nothing was changed. Hand the plan over again.", code="worker-unverified")
                known["v"] = workers()
            ws = known["v"]
            if w not in ws:
                raise PlanError(422, f"action {aid}: worker {w} is not a worker of this installation (it has {', '.join(sorted(ws)) or 'none'}); nothing was changed", code="worker-unknown", workers=sorted(ws))
            st = ws[w]
            if st.get("state") != "available" or st.get("accepting") is False:
                why = st.get("state") if st.get("state") != "available" else "not accepting new runs"
                warnings.append(f"action {aid}: worker {w} is {why} now; the action keeps its requirement and its child waits for {w} (no other worker can take it)")
                return why
            return None

        def worker_effect(a, old):
            """(worker, origin, effect) for action `a` against the stored row `old` (None: new). Refuses what the contract refuses."""
            aid, rev_ = a["id"], rev
            if not old or old["state"] == "superseded":
                if a["has_worker"] and a["worker"]:
                    return a["worker"], rev_, "set", resolve(aid, a["worker"])
                return None, None, None, None
            ow, oo = old.get("worker"), old.get("worker_origin")
            ident = (old["kind"], old["node"], old["recipient"]) != (a["kind"], a["node"], a["recipient"])
            if old["state"] == "scheduled":
                if not a["has_worker"]:
                    w, o, e = ow, oo, ("kept" if ow else None)
                elif a["worker"] is None:
                    w, o, e = None, (rev_ if ow else None), ("cleared" if ow else None)
                elif a["worker"] == ow:
                    w, o, e = ow, oo, "kept"
                else:
                    w, o, e = a["worker"], rev_, ("changed" if ow else "set")
                if ident and w:
                    raise PlanError(409, f"action {aid} requires worker {w} and this revision changes what it is (kind, recipient or delegate node); "
                                         "a requirement belongs to one piece of work. Give the new piece a new action id with its own choice, and leave this one out (it is superseded).",
                                    code="worker-identity", current={"kind": old["kind"], "node": old["node"], "recipient": old["recipient"], "worker": ow})
                return w, o, e, (resolve(aid, w) if e in ("set", "changed") else None)
            # claiming or later: frozen
            if a["has_worker"] and (a["worker"] or None) != (ow or None):
                raise PlanError(409, f"action {aid} is {old['state']} with worker {ow or '(none: the installation places it)'}; its choice froze when it was claimed. "
                                     "Omit worker for it, or give replacement work a new action id with its own choice.", code="worker-frozen", current=ow)
            return ow, oo, ("frozen" if ow else None), None

        with self.tx():
            b0 = self.basis(run_key)
            if expect and b0 != expect:
                raise PlanError(409, "the schedule changed since the preview (a hand-over or a claim came in between); preview the plan again and hand over what it shows", code="stale-preview", basis=b0)
            if dry:
                effects["basis"] = b0
            prev = self.one("SELECT * FROM plans WHERE run_key=?", (run_key,))
            if prev and prev["revision"] and int(prev["revision"][1:]) > int(rev[1:]):
                raise PlanError(409, f"the schedule already holds the plan of {prev['revision']}; {rev} is older", current=prev["revision"])
            if not prev:
                self.db.execute("INSERT INTO plans(run_key,workspace,workflow,run,uid,status,revision,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                                (run_key, m.group(1), m.group(2), m.group(3), wfe_view.get("uid"), status, rev, at, at))
            listed = {a["id"] for a in clean}
            reason = str(dec.get("reason", "")).strip()
            for old in self.actions(run_key):
                if old["id"] in listed:
                    continue
                if old["state"] == "scheduled":
                    self.set_action(run_key, old["id"], state="superseded", note=None,
                                    superseded={"by": rev, "at": at, "reason": reason, "decision": dec.get("text")})
                    effects["superseded"].append(old["id"])
                    for n in self.close_checks(run_key, old["id"], f"the action was superseded by plan {rev} before it was requested", rev):
                        effects["checks"].append({"action": old["id"], "event": n, "effect": "closed"})
                elif old["state"] in IN_FLIGHT and not (old["in_flight"] or {}).get("by"):
                    d = inflight_doc.get(old["id"]) or {"disposition": "let-finish", "reason": "not stated by the revision; nothing is taken back from work already requested"}
                    keep = d.get("awaits") == "retain" and d["disposition"] != "request-stop"
                    self.set_action(run_key, old["id"], in_flight={"by": rev, "at": at, "disposition": d["disposition"], "reason": d.get("reason", ""), "stop": None, "awaits": "retain" if keep else "close"})
                    effects["in_flight"].append({"id": old["id"], "disposition": d["disposition"]})
                    if keep:                                 # explicitly still awaited: shown against the objective of the revision that asked
                        effects["checks"] += [{"action": old["id"], "event": c["name"], "effect": "retained for the objective of " + old["revision"]} for c in self.checks(run_key, old["id"], open_only=True)]
                    else:
                        for n in self.close_checks(run_key, old["id"], f"plan {rev} left this action ({d['disposition']}); its report is no longer awaited", rev):
                            effects["checks"].append({"action": old["id"], "event": n, "effect": "closed"})
            if status in ("done", "cancelled"):
                for old in self.actions(run_key):
                    for n in self.close_checks(run_key, old["id"], f"the task is {status} (plan {rev})", rev):
                        effects["checks"].append({"action": old["id"], "event": n, "effect": "closed"})
            for a in clean:
                old = self.action(run_key, a["id"])
                if status in ("done", "cancelled"):
                    raise PlanError(400, f"a plan that is {status} lists no actions (action {a['id']})")
                if not old:
                    self.db.execute("""INSERT INTO actions(run_key,id,kind,node,recipient,first_revision,revision,state,trigger,due_at,after,request,expects,next,created_at,updated_at)
                                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                                    (run_key, a["id"], a["kind"], a["node"], a["recipient"], rev, rev, "scheduled", json.dumps(a["trigger"]), a["due_at"],
                                     json.dumps(a["after"]), a["request"], a["expects"], a["next"], at, at))
                    w, o, e, un = worker_effect(a, None)
                    self.set_action(run_key, a["id"], can_wait=a["can_wait"], run_profile=a["run_profile"], worker=w, worker_origin=o)
                    effects["scheduled"].append(a["id"])
                    ce = self._apply_awaits(run_key, a, rev, at, submitted, "scheduled")
                elif old["state"] == "scheduled":
                    w, o, e, un = worker_effect(a, old)
                    self.set_action(run_key, a["id"], worker=w, worker_origin=o, kind=a["kind"], node=a["node"], recipient=a["recipient"], revision=rev, trigger=a["trigger"],
                                    due_at=a["due_at"], after=a["after"], request=a["request"], expects=a["expects"], next=a["next"], note=None, can_wait=a["can_wait"],
                                    run_profile=a["run_profile"])   # while scheduled: set, changed, or omitted to follow the defaults
                    effects["updated"].append(a["id"])
                    ce = self._apply_awaits(run_key, a, rev, at, submitted, "scheduled")
                elif old["state"] == "superseded":
                    raise PlanError(409, f"action {a['id']} was superseded by {old['superseded']['by']}; a new attempt at it is a new action id")
                else:  # in flight or delivered: the current plan still stands behind it
                    # agdev_core_redesign p12: the choice froze at claim; omission keeps it, another value is refused.
                    if a["has_run_profile"] and (a["run_profile"] or None) != (old.get("run_profile") or None):
                        raise PlanError(409, f"action {a['id']} is {old['state']} with run_profile {old.get('run_profile') or '(none: the defaults)'}; "
                                             "its choice froze when it was claimed. Omit run_profile for it, or give replacement work a new action id with its own choice.",
                                        current=old.get("run_profile"))
                    w, o, e, un = worker_effect(a, old)
                    self.set_action(run_key, a["id"], revision=rev, expects=a["expects"] or old["expects"], next=a["next"] or old["next"])
                    d = inflight_doc.get(a["id"])
                    if d and old["state"] in IN_FLIGHT:
                        self.set_action(run_key, a["id"], in_flight={"by": rev, "at": at, "disposition": d["disposition"], "reason": d.get("reason", ""), "stop": None})
                    effects["kept"].append(a["id"])
                    ce = self._apply_awaits(run_key, a, rev, at, submitted, old["state"])
                for k, names in ce.items():
                    effects["checks"] += [{"action": a["id"], "event": n, "effect": k} for n in names]
                if e:
                    effects["workers"].append({"action": a["id"], "worker": w, "origin": o, "effect": e, **({"unavailable": un} if un else {})})
            self.db.execute("INSERT INTO revisions(run_key,revision,n,submitted_at,sha256,doc,effects) VALUES(?,?,?,?,?,?,?)",
                            (run_key, rev, int(rev[1:]), at, hashlib.sha256(text.encode()).hexdigest(), text, json.dumps(effects)))
            self.set_plan(run_key, status=status, revision=rev, uid=wfe_view.get("uid"))
            if dry:
                effects["actions"] = [{k: x.get(k) for k in ("id", "kind", "node", "recipient", "state", "run_profile", "worker", "worker_origin")} for x in self.actions(run_key)]
                raise _Preview(effects)
        self.emit(run_key, f"plan.{rev}", {"status": status})
        return effects

    def preview(self, doc, wfe_view, submitted=None, workers=None):
        """What `submit` would do, checked the same way in the same transaction, then rolled back (ch-0012 p2)."""
        try:
            self.submit(doc, wfe_view, submitted, workers=workers, dry=True)
        except _Preview as p:
            return p.effects
        raise PlanError(500, "the preview did not complete")

    # ---- claiming an action for delivery ---------------------------------------------------------
    def claim(self, run_key, aid, receipt):
        """scheduled → claiming, only while the action is still in the plan revision the store holds.
        After this the action is committed to delivery: a revision treats it as in flight."""
        with self.tx():
            a = self.action(run_key, aid)
            p = self.one("SELECT * FROM plans WHERE run_key=?", (run_key,))
            if not a or a["state"] != "scheduled" or not p or p["status"] not in ("active", "ending") or a["revision"] != p["revision"]:
                return None
            self.set_action(run_key, aid, state="claiming", receipt=receipt, claimed_at=now_iso(), error=None)
            return self.action(run_key, aid)

    def supersede(self, run_key, aid, by, reason):
        with self.tx():
            a = self.action(run_key, aid)
            if a and a["state"] == "scheduled":
                self.set_action(run_key, aid, state="superseded", note=None, superseded={"by": by, "at": now_iso(), "reason": reason})
                self.close_checks(run_key, aid, f"the action was superseded: {reason}", by)
                return True
        return False


class _Preview(Exception):
    """Carries a preview's effects out of the transaction, which rolls back."""
    def __init__(self, effects):
        super().__init__("preview")
        self.effects = effects


class _Tx:
    def __init__(self, s):
        self.s = s

    def __enter__(self):
        self.s.lock.acquire()
        self.outer = not self.s.db.in_transaction
        if self.outer:
            self.s.db.execute("BEGIN IMMEDIATE")

    def __exit__(self, et, ev, tb):
        try:
            if self.outer:
                self.s.db.execute("ROLLBACK" if et else "COMMIT")
        finally:
            self.s.lock.release()
        return False


def due_date(a):
    return now_iso(a["due_at"]) if a.get("due_at") else None


def in_window(t, seconds):
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).timestamp() <= t
