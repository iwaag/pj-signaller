"""Recurring tasks (big_long_task p5): a task that outlives any one ponderer run.

A recurring task has its own id, independent of a manifest, a conversation and a run. It records the
objective, the adopted manifest version (resolved once, at adoption, to the catalog commit and SHA-256
WFE returns), its lifecycle state, the next trigger or the reason it waits, and who owes the next move.
Each cycle is one `ponderer/long-task` run, numbered within its task, with the manifest version pinned at
its claim, the request body and the receipt it was requested under, and the hand-over ponderer leaves at
its end (outcome, artifact, proposed next step).

What stays elsewhere, linked by identity: the cycle's plan in its ponderer run (and in this service's
per-run schedule, /task/<run>), the work products with their producing projects, every per-action receipt
in the existing schedule tables. Nothing here decides a cycle's content (ponderer), admission (warden) or
results (the working project). Stdlib only."""
import json, os, re, sqlite3, tempfile, threading, time

import wfe
from store import PlanError, now_iso, parse_duration, parse_time

TID = re.compile(r"^[a-z][a-z0-9-]{1,47}$")
OPEN = ("claimed", "requested", "running", "incomplete")      # a cycle that is not over: at most one per task
IDLE_SYNC = float(os.environ.get("SCHEDULE_IDLE_READ") or 30)   # s: a running cycle's run is looked at this often (idle_cost_watch p2)
STALE_WORK = 90                                               # s: an older reading of WFE's work leaves the cluster's state unknown
STATES = ("idle", "active", "paused", "ended")
WS, WF = "ponderer", "long-task"
INSTANCE = os.environ.get("AGDEV_INSTANCE_ID") or "this installation"
PLACEMENT = {"installation": INSTANCE, "role": "coordinator",
             "reason": "manifest-bound work runs on the coordinator installation: its execution workers read the run folder's manifest.md; "
                       "a delegation to a peer installation does not carry the manifest (big_long_task P4), so a plan that selects one is refused "
                       "at hand-over and the choice goes back to ponderer before anything is dispatched"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS rtasks(
  id TEXT PRIMARY KEY, title TEXT NOT NULL, objective TEXT NOT NULL, person TEXT NOT NULL, label TEXT,
  state TEXT NOT NULL, manifest TEXT NOT NULL, adopted_from INTEGER NOT NULL DEFAULT 1,
  next TEXT, owner TEXT, note TEXT, observed TEXT, ended TEXT,
  created_by TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS rtask_cycles(
  task TEXT NOT NULL, n INTEGER NOT NULL, state TEXT NOT NULL, manifest TEXT NOT NULL, receipt TEXT UNIQUE NOT NULL,
  request TEXT NOT NULL, cause TEXT, placement TEXT, predecessor TEXT,
  run TEXT, job TEXT, claimed_at TEXT NOT NULL, requested_at TEXT, ended_at TEXT, run_state TEXT,
  handover TEXT, handover_at TEXT, outcome TEXT, artifact TEXT, proposed TEXT, missing TEXT,
  observed TEXT, error TEXT, tries INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY(task, n));
CREATE TABLE IF NOT EXISTS rtask_triggers(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, cycle INTEGER NOT NULL, kind TEXT NOT NULL,
  receipt TEXT UNIQUE NOT NULL, at TEXT NOT NULL, by TEXT, detail TEXT, result TEXT, settled_at TEXT);
CREATE TABLE IF NOT EXISTS rtask_log(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, n INTEGER, at TEXT NOT NULL, kind TEXT NOT NULL,
  by TEXT, text TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS rtask_words(
  id INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, words TEXT NOT NULL, by TEXT NOT NULL, source TEXT,
  receipt TEXT UNIQUE, given TEXT NOT NULL, applied_from INTEGER);
CREATE TABLE IF NOT EXISTS rtask_looks(
  id INTEGER PRIMARY KEY AUTOINCREMENT, task TEXT NOT NULL, through_cycle INTEGER NOT NULL, at TEXT NOT NULL,
  by TEXT NOT NULL, by_given TEXT, occasion TEXT NOT NULL, receipt TEXT UNIQUE NOT NULL, via TEXT);
"""
J_TASK = ("manifest", "next", "observed", "ended", "display", "profiles")
J_CYCLE = ("manifest", "cause", "placement", "handover", "proposed", "missing", "observed", "display", "runs", "profiles", "cycle_context")
TITLE_MAX = 40


PROFILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def parse_profiles(v):
    """ultracheap_task p1: {support?: <profile>, projects?: {<project>: <profile>}}, at least one."""
    if not isinstance(v, dict):
        raise PlanError(400, "profiles is {support?: <profile>, projects?: {<project>: <profile>}}")
    out = {}
    if v.get("support") is not None:
        if not isinstance(v["support"], str) or not PROFILE.match(v["support"]):
            raise PlanError(400, f"profiles.support: {v['support']!r} is not a profile name")
        out["support"] = v["support"]
    pr = v.get("projects") or {}
    if not isinstance(pr, dict) or any(not isinstance(k, str) or not PROFILE.match(k) or not isinstance(x, str) or not PROFILE.match(x) for k, x in pr.items()):
        raise PlanError(400, "profiles.projects is {<project>: <profile>}")
    if pr:
        out["projects"] = dict(pr)
    if not out:
        raise PlanError(400, "profiles names at least one profile (support, or one for a project)")
    return out


def describe_profiles(p):
    if not p:
        return "none (the workflows' own)"
    return ", ".join(([f"support {p['support']}"] if p.get("support") else []) + [f"{k} {v}" for k, v in (p.get("projects") or {}).items()])


def profile_args(tid, p):
    """The `agdev core request` options of a cycle's frozen profiles: the task's assignment (docs/assignments.md in the core)."""
    if not p:
        return []
    args = ["--task", tid]
    if p.get("support"):
        args += ["--profile", p["support"]]
    for k, v in (p.get("projects") or {}).items():
        args += ["--profile-for", f"{k}={v}"]
    return args


def short_title_or_none(v):
    try:
        return short_title(v, "title")
    except PlanError:
        return None


def short_title(v, what):
    """A display title (big_long_task p7 ex1): one short line the owner reads at a glance, or None."""
    if v is None:
        return None
    t = re.sub(r"\s+", " ", str(v)).strip()
    if not t:
        return None
    if len(t) > TITLE_MAX:
        raise PlanError(400, f"{what} is a short display title of at most {TITLE_MAX} characters (got {len(t)}): the long text belongs in the outcome or objective")
    return t


def _dump(v):
    return v if v is None or isinstance(v, str) else json.dumps(v, ensure_ascii=False)


def resolve_manifest(ref):
    """`<id>@v<N>` (or `<id>`: its latest accepted version) → the pin WFE returns: version, sha256, catalog commit."""
    m = re.fullmatch(r"([a-z0-9][a-z0-9-]*)(?:@v([0-9]+))?", str(ref or "").strip())
    if not m:
        raise PlanError(400, 'manifest is "<id>@v<N>" (or "<id>" for its latest accepted version): agdev core manifest list')
    mid, ver = m.group(1), m.group(2)
    try:
        if not ver:
            view = wfe.api(f"manifests/{wfe.q(mid)}")
            vs = (view.get("manifest") or view).get("versions") or view.get("versions") or []
            if not vs:
                raise PlanError(409, f"manifest {mid} has no accepted version; a recurring task adopts an accepted one")
            ver = str(max(int(v["version"]) for v in vs))
        v = wfe.api(f"manifests/{wfe.q(mid)}/versions/{ver}?format=json")
    except wfe.WfeError as e:
        raise PlanError(404 if "404" in str(e) else 502, f"manifest {mid}@v{ver or '?'} cannot be resolved by WFE: {e}")
    cat = v.get("catalog") or {}
    if not v.get("sha256") or not cat.get("commit"):
        raise PlanError(502, f"WFE did not return the catalog commit and hash of {mid}@v{ver}")
    pin = {"ref": f"{mid}@v{int(v['version'])}", "manifest": mid, "version": int(v["version"]), "sha256": v["sha256"], "bytes": v.get("bytes"),
           "commit": cat["commit"], "path": cat.get("path"), "accepted": {"by": v.get("by"), "at": v.get("at")}, "resolved_at": now_iso()}
    # situation_aware_workflow p1: the review the person agreed to for the ordinary cycle (docs/manifests.md in the core)
    pin["review_policy"] = cycle_policy(v.get("reviewPolicy"), pin["ref"])
    return pin


def cycle_policy(rp, ref):
    """situation_aware_workflow p1: the part of a version's review policy a cycle run is given (WFE checks it against the
    version at the request): delegated / required with the manifest's clause and reserved points, or unspecified."""
    if not rp:
        return {"ordinaryCycle": "unspecified", "basis": f"{ref} has no review policy: the cycle keeps the workflow's own review behavior"}
    return {"ordinaryCycle": rp["ordinaryCycle"], "clause": rp["clause"], "points": rp.get("points") or [],
            "basis": f"{ref} review policy {'bound' if rp.get('basis') == 'bound' else 'accepted'} by {rp.get('by')} at {rp.get('at')}"}


def policy_words(p):
    if not p:
        return "not read at the claim (WFE gives the version's)"
    if p["ordinaryCycle"] == "delegated":
        return f"delegated: the ordinary cycle's result is delivered without waiting for the person (\"{p['clause']}\")"
    if p["ordinaryCycle"] == "required":
        return f"required: the person reviews each cycle (\"{p['clause']}\")"
    return "unspecified: the workflows' own review behavior is kept"


def parse_next(doc):
    """ponderer's proposed next step: continue at a time or event, await a decision, or finish."""
    nx = doc.get("next")
    if isinstance(nx, str):
        nx = {"action": nx}
    if not isinstance(nx, dict):
        raise PlanError(400, 'next is {action: continue, in|at|event|when: free} | {action: await, decision, who} | {action: finish, reason}')
    act = nx.get("action")
    if act == "continue":
        if len([k for k in ("in", "at", "event", "when") if nx.get(k)]) != 1:
            raise PlanError(400, "next.action continue names one of in (a duration: 10m, 2h, 1d), at (an ISO time), event (a name) or when: free (as soon as the cluster is free)")
        if nx.get("when"):
            if str(nx["when"]).strip().lower() != "free":
                raise PlanError(400, "next.when is free (as soon as the cluster is free)")
            return {"action": "continue", "free": True, "why": nx.get("why")}
        try:
            if nx.get("in"):
                return {"action": "continue", "at": now_iso(time.time() + parse_duration(nx["in"])), "from": f"in {nx['in']}", "why": nx.get("why")}
            if nx.get("at"):
                return {"action": "continue", "at": now_iso(parse_time(nx["at"])), "why": nx.get("why")}
        except ValueError as e:
            raise PlanError(400, f"next: {e}")
        if not re.fullmatch(r"[a-z][a-z0-9.-]{0,63}", str(nx["event"])):
            raise PlanError(400, "next.event is a short name ([a-z][a-z0-9.-]*)")
        return {"action": "continue", "event": nx["event"], "why": nx.get("why")}
    if act == "await":
        if not str(nx.get("decision") or "").strip() or not str(nx.get("who") or "").strip():
            raise PlanError(400, "next.action await names the decision awaited and who makes it (who: the person, or another party)")
        who, given = wfe.as_person(nx["who"])             # a name that is not an agent identity is the installation's person
        return {"action": "await", "decision": nx["decision"].strip(), "who": who, **({"who_given": given} if given else {})}
    if act == "finish":
        if not str(nx.get("reason") or "").strip():
            raise PlanError(400, "next.action finish gives the reason")
        return {"action": "finish", "reason": nx["reason"].strip()}
    raise PlanError(400, "next.action is continue, await or finish")


class Recurring:
    def __init__(self, store, public):
        self.S, self.db, self.public = store, store.db, public
        self._synced = {}                             # (task, cycle) → when its run was last looked at without error
        self.db.executescript(SCHEMA)                 # additive: new tables beside the p1/p2 ones; nothing existing changes
        for table in ("rtasks", "rtask_cycles"):      # p7 ex1: display titles (a short task name; a cycle's work, result and artifact titles)
            try:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN display TEXT")
            except sqlite3.OperationalError:
                pass
        try:                                              # expo p2: the cycle's runs (its own, then those it delegated), read once when it ends
            self.db.execute("ALTER TABLE rtask_cycles ADD COLUMN runs TEXT")
        except sqlite3.OperationalError:
            pass
        for table in ("rtasks", "rtask_cycles"):      # ultracheap_task p1: the task's execution profiles; a cycle's, frozen at its claim
            try:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN profiles TEXT")
            except sqlite3.OperationalError:
                pass
        self._runs_try = {}                               # (task, n) → last time reading its runs failed (retry no more than once a minute)
        for table, col in (("rtasks", "person_given"), ("rtasks", "owner_given"), ("rtask_log", "by_given"), ("rtask_words", "by_given")):
            try:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {col} TEXT")
            except sqlite3.OperationalError:
                pass
        try:                                              # situation_aware_workflow p1: the cycle context frozen at the claim
            self.db.execute("ALTER TABLE rtask_cycles ADD COLUMN cycle_context TEXT")
        except sqlite3.OperationalError:
            pass
        self._obs = {}
        self._latest = {}                                 # manifest id → (read at, accepted-latest pin or None)
        self._latest_reading = set()                      # manifest ids being read in the background
        self._free_since = {}                             # task → first time the cluster was seen free (reset when not)
        self._free_go = None                              # the one free-waiting task whose turn it is this tick
        self._free_unknown = {}                           # task → (since, why): its free check could not read the cluster

    # ---- records ---------------------------------------------------------------------------
    def url(self, tid):
        return f"{self.public}/recurring/{tid}"

    def _one_person(self, t):
        """One person per installation: the core's person stands in for whatever the task stored (kept as person_given)."""
        per = wfe.the_person()
        if per and t.get("person") != per:
            t = {**t, "person_given": t.get("person_given") or t["person"], "person": per, "owner": per if t.get("owner") == t["person"] else t.get("owner")}
        return t

    def task(self, tid):
        r = self.S.one("SELECT * FROM rtasks WHERE id=?", (tid,))
        return self._one_person(self.S._j(r, *J_TASK)) if r else None

    def tasks(self):
        return [self._one_person(self.S._j(r, *J_TASK)) for r in self.S.rows("SELECT * FROM rtasks ORDER BY created_at")]

    def cycles(self, tid):
        return [self.S._j(r, *J_CYCLE) for r in self.S.rows("SELECT * FROM rtask_cycles WHERE task=? ORDER BY n", (tid,))]

    def cycle(self, tid, n):
        r = self.S.one("SELECT * FROM rtask_cycles WHERE task=? AND n=?", (tid, n))
        return self.S._j(r, *J_CYCLE) if r else None

    def cycle_of_run(self, run_key):
        r = self.S.one("SELECT * FROM rtask_cycles WHERE run=?", (run_key,))
        return self.S._j(r, *J_CYCLE) if r else None

    def words(self, tid):
        return [{"id": r["id"], "words": r["words"], "by": r["by"], "by_given": r["by_given"], "source": r["source"], "receipt": r["receipt"], "given": r["given"], "applied_from": r["applied_from"]}
                for r in self.S.rows("SELECT * FROM rtask_words WHERE task=? ORDER BY id", (tid,))]

    def give_words(self, tid, doc, by):
        """A person's words about the task as a whole, kept verbatim. They do not start, resume or turn on anything: the next claim carries them."""
        words = doc.get("words")
        if not isinstance(words, str) or not words.strip():
            raise PlanError(400, "words is required: what the person said, verbatim")
        source = str(doc.get("source") or "").strip() or None
        by, by_given = wfe.as_person(by)
        receipt = str(doc.get("receipt") or "").strip() or None
        with self.S.tx():
            t = self._need(tid)
            if t["state"] == "ended":
                raise PlanError(409, f"{tid} has ended; it takes no more words (its history stays readable)")
            if receipt:
                r = self.S.one("SELECT * FROM rtask_words WHERE receipt=?", (receipt,))
                if r:
                    if r["task"] != tid:
                        raise PlanError(409, f"receipt {receipt} was used for another task")
                    return {**next(w for w in self.words(tid) if w["id"] == r["id"]), "applies_from": r["applied_from"] or self._next_n(tid), "duplicate": True}
            at = now_iso()
            cur = self.db.execute("INSERT INTO rtask_words(task,words,by,by_given,source,receipt,given) VALUES(?,?,?,?,?,?,?)", (tid, words, by, by_given, source, receipt, at))
            nxt = self._next_n(tid)
            self.log(tid, "words", f"words about the task as a whole from {by}" + (f" ({source})" if source else "") + f"; they go into cycle {nxt}'s request (or the next claimed)", by, detail={"id": cur.lastrowid})
            return {**next(w for w in self.words(tid) if w["id"] == cur.lastrowid), "applies_from": nxt, "duplicate": False}

    # ---- looks (expo p2): what the person has looked at, per recurring task ---------------------------
    @staticmethod
    def _look(r):
        return {"through_cycle": r["through_cycle"], "at": r["at"], "by": r["by"], "by_given": r["by_given"], "occasion": json.loads(r["occasion"]),
                "receipt": r["receipt"], "via": r["via"]}

    def looks(self, tid):
        return [self._look(r) for r in self.S.rows("SELECT * FROM rtask_looks WHERE task=? ORDER BY id", (tid,))]

    def looked(self, tid):
        """(the task's latest look: the one through the latest cycle, the latest posted of those, or None; cycles ended after it, or None)."""
        r = self.S.one("SELECT * FROM rtask_looks WHERE task=? ORDER BY through_cycle DESC, id DESC", (tid,))
        if not r:
            return None, None
        n = self.S.one("SELECT COUNT(*) AS k FROM rtask_cycles WHERE task=? AND state='ended' AND n>?", (tid, r["through_cycle"]))["k"]
        l = self._look(r)
        return {k: l[k] for k in ("through_cycle", "at", "by", "occasion")}, n

    def give_look(self, tid, doc, by):
        """The person looked over the task as it stood through cycle N on an occasion. It touches nothing else: not the pace, the
        words, the manifest or the state; it claims nothing and wakes nothing. Not an approval of any cycle."""
        receipt = str(doc.get("receipt") or "").strip()
        if not receipt:
            raise PlanError(400, "receipt is required: the poster's id for this look (the same receipt twice records once)")
        try:
            if isinstance(doc.get("through_cycle"), bool):
                raise ValueError
            through = int(doc.get("through_cycle"))
        except (TypeError, ValueError):
            raise PlanError(400, "through_cycle is required: the number of the cycle looked through")
        oc = doc.get("occasion")
        label = str(oc.get("label") or "").strip() if isinstance(oc, dict) else ""
        if not label:
            raise PlanError(400, 'occasion is required: {label: "<free text>", ref?: "<url or run>"}')
        occasion = {"label": label, **({"ref": str(oc["ref"]).strip()} if str(oc.get("ref") or "").strip() else {})}
        who = str(doc.get("by") or "").strip()
        if not who:
            raise PlanError(400, "by is required: who looked")
        by, by_given = wfe.as_person(who)
        via = str(doc.get("via") or "").strip() or None
        with self.S.tx():
            self._need(tid)
            r = self.S.one("SELECT * FROM rtask_looks WHERE receipt=?", (receipt,))
            if r:
                if r["task"] != tid:
                    raise PlanError(409, f"receipt {receipt} was used for another task")
                return {"ok": True, "duplicate": True, "look": self._look(r)}
            c = self.cycle(tid, through)
            if not c:
                raise PlanError(422, f"{tid} has no cycle {through}: a look is through a cycle that exists (the latest is {self._next_n(tid) - 1})")
            if c["state"] != "ended":
                raise PlanError(422, f"cycle {through} of {tid} is {c['state']}, not ended: a look is through a cycle that has ended")
            at = now_iso()
            self.db.execute("INSERT INTO rtask_looks(task,through_cycle,at,by,by_given,occasion,receipt,via) VALUES(?,?,?,?,?,?,?,?)",
                            (tid, through, at, by, by_given, json.dumps(occasion, ensure_ascii=False), receipt, via))
            self.log(tid, "look", f"looked over through cycle {through} by {by} ({label})", by, n=through,
                     detail={"through_cycle": through, "occasion": occasion, "receipt": receipt, **({"via": via} if via else {})}, at=at)
            return {"ok": True, "duplicate": False, "look": self._look(self.S.one("SELECT * FROM rtask_looks WHERE receipt=?", (receipt,)))}

    # ---- the runs of a cycle (expo p2) ---------------------------------------------------------------
    def ensure_runs(self, c, wait=60):
        """An ended cycle's runs: its own, then every run it delegated, read from the core's record of the run once and kept.
        An unreadable core leaves them None (retried no sooner than `wait` seconds later)."""
        if c.get("runs") is not None or c["state"] != "ended" or not c.get("run"):
            return c.get("runs")
        key = (c["task"], c["n"])
        if time.time() - self._runs_try.get(key, 0) < wait:
            return None
        self._runs_try[key] = time.time()
        try:
            ws, wf, run = c["run"].split("/")
            rec = (wfe.run_view(ws, wf, run) or {}).get("record") or {}
        except (wfe.WfeError, ValueError):
            return None
        runs = [c["run"]]
        for d in (rec.get("delegations") or {}).values():
            ch = (d or {}).get("child") or {}
            k = str(ch.get("uid") or "").split("#")[0] or (f"{ch.get('project') or ch.get('workspace')}/{ch.get('workflow')}/{ch.get('run')}" if ch.get("run") else "")
            if k and k not in runs:
                runs.append(k)
        self.set_cycle(c["task"], c["n"], runs=runs)
        self._runs_try.pop(key, None)
        return runs

    def open_cycle(self, tid):
        r = self.S.one(f"SELECT * FROM rtask_cycles WHERE task=? AND state IN ({','.join('?' * len(OPEN))}) ORDER BY n DESC", (tid, *OPEN))
        return self.S._j(r, *J_CYCLE) if r else None

    def triggers(self, tid):
        return [self.S._j(r, "detail") for r in self.S.rows("SELECT * FROM rtask_triggers WHERE task=? ORDER BY seq", (tid,))]

    def log(self, tid, kind, text, by=None, n=None, detail=None, at=None):
        by, given = wfe.as_person(by) if by else (by, None)      # a person's name that differs is recorded as the person, the given spelling beside it
        with self.S.lock:
            self.db.execute("INSERT INTO rtask_log(task,n,at,kind,by,by_given,text,detail) VALUES(?,?,?,?,?,?,?,?)", (tid, n, at or now_iso(), kind, by, given, text, _dump(detail)))

    def history(self, tid):
        return [self.S._j(r, "detail") for r in self.S.rows("SELECT * FROM rtask_log WHERE task=? ORDER BY seq", (tid,))]

    def set_task(self, tid, **f):
        f["updated_at"] = now_iso()
        f = {k: _dump(v) if k in J_TASK else v for k, v in f.items()}
        with self.S.lock:
            self.db.execute(f"UPDATE rtasks SET {', '.join(k + '=?' for k in f)} WHERE id=?", (*f.values(), tid))

    def set_cycle(self, tid, n, **f):
        f["updated_at"] = now_iso()
        f = {k: _dump(v) if k in J_CYCLE else v for k, v in f.items()}
        with self.S.lock:
            self.db.execute(f"UPDATE rtask_cycles SET {', '.join(k + '=?' for k in f)} WHERE task=? AND n=?", (*f.values(), tid, n))

    def _need(self, tid):
        t = self.task(tid)
        if not t:
            raise PlanError(404, f"no recurring task {tid}")
        return t

    # ---- operations (each one transaction, serialized with the claim) ----------------------------
    def create(self, doc, by):
        tid = str(doc.get("id") or "").strip()
        title = str(doc.get("title") or "").strip()
        objective = str(doc.get("objective") or "").strip()
        given = str(doc.get("person") or "").strip() or None
        person = wfe.the_person() or given or str(by or "").strip()
        person_given = given if given and given != person else None
        if not TID.match(tid):
            raise PlanError(400, "id is [a-z][a-z0-9-]{1,47}: the task's own name, independent of the manifest and of any run")
        if not title or not objective or not person:
            raise PlanError(400, "title, objective and person (whom the task serves) are required")
        pin = resolve_manifest(doc.get("manifest"))
        profiles = parse_profiles(doc.get("profiles")) if doc.get("profiles") is not None else None
        at = now_iso()
        with self.S.tx():
            if self.task(tid):
                raise PlanError(409, f"recurring task {tid} exists", url=self.url(tid))
            self.db.execute("INSERT INTO rtasks(id,title,objective,person,person_given,label,state,manifest,adopted_from,next,owner,created_by,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (tid, title, objective, person, person_given, (str(doc.get("label") or "").strip() or None), "idle", _dump(pin), 1,
                             _dump({"kind": "start", "text": "created idle: nothing runs until it is started"}), person, by, at, at))
            self.log(tid, "created", f"created idle by {by}; adopted {pin['ref']} (catalog {pin['commit'][:12]}, sha256 {pin['sha256'][:12]}…)", by, detail={"manifest": pin}, at=at)
            if profiles:
                self.set_task(tid, profiles=profiles)
                self.log(tid, "profiles", f"execution profiles: {describe_profiles(profiles)}", by, detail={"profiles": profiles}, at=at)
        return self.task(tid)

    def set_profiles(self, tid, doc, by):
        """ultracheap_task p1: the task's execution profiles ({support, projects: {<project>: <profile>}}; null clears them). They apply
        from the next claimed cycle; a cycle already claimed keeps the ones it was claimed with (its receipt sends the same request)."""
        profiles = parse_profiles(doc.get("profiles")) if doc.get("profiles") is not None else None
        with self.S.tx():
            t = self._need(tid)
            if t["state"] == "ended":
                raise PlanError(409, f"{tid} has ended")
            self.set_task(tid, profiles=profiles)
            self.log(tid, "profiles", f"execution profiles from cycle {self._next_n(tid)}: {describe_profiles(profiles)}", by, detail={"profiles": profiles})
        return self.task(tid)

    def start(self, tid, by, note=None, opening=None):
        """An explicit start: the first cycle of an idle task, or the next cycle of a task that waits for a decision."""
        with self.S.tx():
            t = self._need(tid)
            self._check_opening(tid, t, opening)
            if t["state"] == "ended":
                raise PlanError(409, f"{tid} has ended; its history stays readable and nothing more starts")
            decided = (t.get("next") or {}).get("kind") == "decision"
            if t["state"] == "paused" and not decided:
                raise PlanError(409, f"{tid} is paused; resume it first")
            oc = self.open_cycle(tid)
            if oc:
                raise PlanError(409, f"cycle {oc['n']} of {tid} is still open ({oc['state']}); one cycle at a time", cycle=oc["n"])
            n = self._next_n(tid)
            self.set_task(tid, state="active", note=(note or None), owner="signaller",
                          next={"kind": "now", "cycle": n, "by": by, "at": now_iso(), "text": f"started by {by}: cycle {n} is requested at once"})
            self._trigger(tid, n, "start", f"trigger:{tid}:c{n}:start:{int(time.time())}", by, {"note": note})
            self.log(tid, "start", f"{by} started the task: cycle {n} is due now" + (f" (note: {note})" if note else "")
                     + (" — the answer to the decision the paused task waited for; the task runs again" if t["state"] == "paused" else ""), by, n=n)
        return self.task(tid)

    def next_view(self, tid, nx):
        """The task's next step as stored, and for a decision the history entry that opened it (situation_aware_workflow p2):
        `opened {seq, at, kind}` — the cancellation of a cycle without a hand-over, or the hand-over that proposed to await
        it. The same decision keeps its entry; a later one has another."""
        if not nx or nx.get("kind") != "decision":
            return nx
        n = nx.get("cycle")
        for h in reversed(self.history(tid)):
            if (h["kind"] == "cycle-cancelled" and h.get("n") == n) or (h["kind"] == "next" and n is not None and h.get("n") == n - 1):
                # ensure_notification p2: why the person decides, and the evidence, carried with the decision
                if h["kind"] == "cycle-cancelled":
                    why = {"basis": "person-only", "reason": f"cycle {n}'s run was cancelled without a hand-over: whether the long task goes on (start cycle {n} or end the task) is the person's; no agent was given that authority",
                           "evidence": [f"{tid} history seq {h['seq']} (cycle-cancelled)"]}
                else:
                    why = {"basis": "reserved", "reason": f"cycle {n - 1}'s hand-over proposed to await the person's decision: {nx.get('text') or ''}".strip(),
                           "evidence": [f"{tid} history seq {h['seq']} (next after cycle {n - 1})"]}
                t = self.task(tid) or {}
                if t.get("manifest"):
                    m = t["manifest"]
                    why["evidence"].append(f"manifest {m.get('manifest') or m.get('id') or ''}@v{m.get('version', '?')}" if isinstance(m, dict) else f"manifest {m}")
                return {**nx, "opened": {"seq": h["seq"], "at": h["at"], "kind": h["kind"]}, "assignment": why}
        return nx

    def _check_opening(self, tid, t, opening):
        """ensure_notification p2: an answer to a decision names the opening it was shown (`opening`: the history seq);
        checked inside the transaction, so a stale tab cannot start or end a later cycle. None: not named (the CLI, an
        agent's own operation), unchecked as before."""
        if opening is None:
            return
        try:
            opening = int(opening)
        except (TypeError, ValueError):
            raise PlanError(400, "opening is the history seq of the decision shown")
        nx = self.next_view(tid, t.get("next"))
        cur = (nx or {}).get("opened", {}).get("seq") if (nx or {}).get("kind") == "decision" else None
        if cur != opening:
            raise PlanError(409, f"the decision shown (opened at seq {opening}) is no longer {tid}'s: "
                            + (f"it now waits on the decision opened at seq {cur}" if cur is not None else f"its next step is now {(nx or {}).get('kind')}")
                            + "; reload the page", code="stale-decision", opening=cur)

    def pause(self, tid, by, reason=None):
        with self.S.tx():
            t = self._need(tid)
            if t["state"] != "active":
                raise PlanError(409, f"{tid} is {t['state']}; only an active task is paused")
            oc = self.open_cycle(tid)
            self.set_task(tid, state="paused", owner=t["person"])
            self.log(tid, "pause", f"{by} paused the task: no further cycle is claimed" + (f" — {reason}" if reason else "")
                     + (f". Cycle {oc['n']} was already {oc['state']} ({oc.get('run') or 'not requested yet'}): it is in flight; its run's own controls decide what becomes of it" if oc else ""),
                     by, n=oc["n"] if oc else None, detail={"in_flight": {"n": oc["n"], "state": oc["state"], "run": oc.get("run")} if oc else None})
        return self.task(tid)

    def resume(self, tid, by):
        with self.S.tx():
            t = self._need(tid)
            if t["state"] != "paused":
                raise PlanError(409, f"{tid} is {t['state']}; only a paused task is resumed")
            nx = t.get("next") or {}
            if nx.get("kind") == "finish":                 # ponderer's finish, proposed while paused, takes effect now
                self.set_task(tid, state="ended", owner=None, next={"kind": "ended", "text": f"ponderer finished the task after cycle {nx.get('cycle')}: {nx.get('reason')} (applied at resume by {by})"},
                              ended={"by": "ponderer", "at": now_iso(), "reason": nx.get("reason"), "after_cycle": nx.get("cycle"), "applied_by": by})
                self.db.execute("UPDATE rtask_triggers SET result=?, settled_at=? WHERE task=? AND result IS NULL", ("not used: the task ended", now_iso(), tid))
                self.log(tid, "resume", f"{by} resumed the task; ponderer's proposal to finish after cycle {nx.get('cycle')} applied: the task ended", by)
                return self.task(tid)
            self.set_task(tid, state="active", owner="signaller")
            self.log(tid, "resume", f"{by} resumed the task: the open cycle and any due trigger are reconciled before work is issued", by)
        return self.task(tid)

    # ---- the run/stop flag (big_long_task p8) ----------------------------------------------------------
    def run_info(self, t, oc=None):
        """The task's run/stop flag as the owner reads it: on (active) or off (paused, idle), the cycle in flight (which
        the flag never touches), what comes next when it is on, and a finish ponderer proposed while it was off."""
        oc = oc if oc is not None else self.open_cycle(t["id"])
        nx = t.get("next") or {}
        return {"on": t["state"] == "active", "settable": t["state"] != "ended", "in_flight": oc["n"] if oc else None,
                "then": self._then(t, oc), "finish_proposed": nx.get("reason") if nx.get("kind") == "finish" else None}

    def _then(self, t, oc):
        nx, tid = t.get("next") or {}, t["id"]
        if t["state"] == "ended":
            return "the task has ended; nothing more is issued"
        if t["state"] == "idle":
            return "created idle: turning it on starts cycle 1 at once"
        if oc:
            return f"cycle {oc['n']} is in flight ({oc['state']}); what follows it is its hand-over's proposal"
        n = self._next_n(tid)
        if nx.get("kind") == "finish":
            return f"ponderer proposed to finish after cycle {nx.get('cycle')}: turning it on ends the task ({nx.get('reason')})"
        if any(x["cycle"] == n and not x.get("result") for x in self.triggers(tid)):
            return f"cycle {n}'s trigger has come: it is requested within seconds"
        if nx.get("kind") == "time" and nx.get("at"):
            return (f"cycle {n} was due at {nx['at']}: it is requested within seconds" if parse_time(nx["at"]) <= time.time()
                    else f"cycle {n} at {nx['at']}")
        if nx.get("kind") == "free":
            unk = self._free_unknown.get(tid)
            if unk:
                return f"cycle {n} starts as soon as the cluster is free — free wait: cluster state unknown since {unk[0]} ({unk[1]})"
            return f"cycle {n} starts as soon as the cluster is free"
        if nx.get("kind") == "event":
            return f"cycle {n} when event {nx.get('event')} is delivered"
        if nx.get("kind") == "decision":
            return f"waits for {nx.get('who')}'s decision: {nx.get('text')}"
        return nx.get("text") or "nothing is due"

    def set_run(self, tid, on, by, reason=None, confirm_finish=False):
        """Set the flag to a value; repeating it changes nothing. Off: no new cycle is issued, a cycle in flight finishes
        under its run's own controls. On: nothing is issued by the flip itself (except an idle task's first cycle); the
        next cycle comes at its own time, on the next tick when that time has passed, or with its event."""
        with self.S.tx():
            t = self._need(tid)
            s, nx = t["state"], t.get("next") or {}
            if s == "ended":
                raise PlanError(409, f"{tid} has ended; its flag cannot be set (history stays readable)")
            changed = False
            if not on:
                if s == "active":
                    self.pause(tid, by, reason)
                    changed = True
            else:
                if s == "paused" and nx.get("kind") == "finish" and not confirm_finish:
                    raise PlanError(409, f"ponderer proposed to finish {tid} after cycle {nx.get('cycle')}: {nx.get('reason')}. "
                                         "Turning it on ends the task; send confirm_finish: true to do so", code="finish-proposed",
                                    finish_proposed=nx.get("reason"), cycle=nx.get("cycle"))
                if s == "paused":
                    self.resume(tid, by)
                    changed = True
                elif s == "idle":
                    self.start(tid, by, reason)
                    changed = True
            t = self.task(tid)
            oc = self.open_cycle(tid)
            if t["state"] == "ended":
                effect = f"the task ended as ponderer proposed after cycle {nx.get('cycle')}: {nx.get('reason')}"
            elif on and s == "idle":
                effect = f"started: cycle {oc['n'] if oc else 1} is requested now"
            elif not on and s == "idle":
                effect = "idle: nothing runs until it is started"
            elif not on and oc:
                effect = f"cycle {oc['n']} continues ({oc['state']}); nothing is issued after it"
            elif not on:
                then = self._then({**t, "state": "active"}, None)
                effect = f"nothing is issued; next would have been: {then}"
            else:
                effect = self._then(t, oc)
            if changed:
                self.log(tid, "run", f"{by} set the run flag {'on' if on else 'off'}: {effect}", by, detail={"on": bool(on), "from": s})
        return {"changed": changed, "effect": effect, "run": self.run_info(self.task(tid), oc), "state": self.task(tid)["state"]}

    def end(self, tid, by, reason=None, opening=None):
        with self.S.tx():
            t = self._need(tid)
            if t["state"] == "ended":
                return t
            self._check_opening(tid, t, opening)
            oc = self.open_cycle(tid)
            self.set_task(tid, state="ended", owner=None, next={"kind": "ended", "text": f"ended by {by}" + (f": {reason}" if reason else "")},
                          ended={"by": by, "at": now_iso(), "reason": reason, "in_flight": oc["n"] if oc else None})
            with self.S.lock:
                self.db.execute("UPDATE rtask_triggers SET result=?, settled_at=? WHERE task=? AND result IS NULL", ("not used: the task ended", now_iso(), tid))
            self.log(tid, "end", f"{by} ended the task: future triggers are suppressed; history and artifact links stay readable"
                     + (f". Cycle {oc['n']} is still {oc['state']}: its run continues under its own controls and its hand-over is recorded, but nothing follows it" if oc else ""), by)
        return self.task(tid)

    @staticmethod
    def _moved(cur, pin):
        return ([f"version v{cur['version']} → v{pin['version']}"] if pin["version"] != cur["version"] else []) \
            + ([f"catalog commit {str(cur.get('commit'))[:12]} → {pin['commit'][:12]}"] if pin["commit"] != cur.get("commit") else []) \
            + ([f"sha256 {str(cur.get('sha256'))[:12]}… → {pin['sha256'][:12]}…"] if pin["sha256"] != cur.get("sha256") else [])

    @staticmethod
    def _same_pin(a, b):
        return a["version"] == b["version"] and a.get("commit") == b.get("commit") and a.get("sha256") == b.get("sha256")

    def accepted_latest(self, mid, cache=60):
        """The latest accepted version of a manifest as WFE has it (refreshed ~every 60 s per manifest id), or None when
        unread or unreadable. fixes/longtask_board p1 (P1): the views never wait on WFE for it: a stale or missing value is
        refreshed in the background and the last known one is returned meanwhile (None before the first reading)."""
        hit = self._latest.get(mid)
        if hit and time.time() - hit[0] < cache:
            return hit[1]
        if mid not in self._latest_reading:
            self._latest_reading.add(mid)

            def read():
                try:
                    try:
                        pin = resolve_manifest(mid)
                    except PlanError:
                        pin = None
                    self._latest[mid] = (time.time(), pin)
                finally:
                    self._latest_reading.discard(mid)
            threading.Thread(target=read, daemon=True, name=f"manifest-{mid}").start()
        return hit[1] if hit else None

    def _read_latest(self, t):
        """At a claim: the manifest's latest accepted version read afresh (never from the cache), or (None, why)."""
        try:
            return resolve_manifest(t["manifest"]["manifest"]), None
        except PlanError as e:
            return None, str(e)[:300]

    def deliver_trigger(self, tid, cycle, by, receipt=None, event=None):
        """A delivery of a cycle's trigger (the time came, an event, or a repeat of either). The dispatcher claims a
        cycle at most once: a delivery for a cycle already claimed is recorded and changes nothing."""
        with self.S.tx():
            t = self._need(tid)
            n_next = self._next_n(tid)
            if cycle is None:
                cycle = n_next
            cycle = int(cycle)
            rc = receipt or f"trigger:{tid}:c{cycle}:{event or 'manual'}:{int(time.time() * 1000)}"
            have = self.S.one("SELECT * FROM rtask_triggers WHERE receipt=?", (rc,))
            if have:
                return {"duplicate": True, **self.S._j(have, "detail")}
            c = self.cycle(tid, cycle)
            res = None
            if c:
                res = f"cycle {cycle} was already claimed ({c['claimed_at']}, receipt {c['receipt']}): nothing new"
            elif cycle != n_next:
                res = f"not the next cycle (the next is {n_next}): nothing new"
            elif t["state"] == "ended":
                res = "not used: the task ended"
            self._trigger(tid, cycle, "event" if event else "delivery", rc, by, {"event": event}, result=res)
            self.log(tid, "trigger", f"trigger of cycle {cycle} delivered by {by}" + (f" (event {event})" if event else "") + (f": {res}" if res else ""), by, n=cycle, detail={"receipt": rc})
        return self.S._j(self.S.one("SELECT * FROM rtask_triggers WHERE receipt=?", (rc,)), "detail")

    def _trigger(self, tid, cycle, kind, receipt, by, detail=None, result=None):
        self.db.execute("INSERT OR IGNORE INTO rtask_triggers(task,cycle,kind,receipt,at,by,detail,result,settled_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (tid, cycle, kind, receipt, now_iso(), by, _dump(detail), result, now_iso() if result else None))

    def _next_n(self, tid):
        r = self.S.one("SELECT MAX(n) AS n FROM rtask_cycles WHERE task=?", (tid,))
        return ((r or {}).get("n") or 0) + 1

    # ---- the hand-over at the end of a cycle ------------------------------------------------------
    def handover(self, tid, n, doc, by):
        nx = parse_next(doc)
        outcome = str(doc.get("outcome") or "").strip()
        if not outcome:
            raise PlanError(400, "outcome is required: what this cycle achieved, in a few sentences")
        art = doc.get("artifact")
        if not art or not (isinstance(art, str) or isinstance(art, list)):
            raise PlanError(400, "artifact is required: a link (or a list of links) to the result or the evidence")
        rec = {"outcome": outcome, "artifact": art, "next": nx, "open_question": (str(doc.get("open_question") or "").strip() or None),
               "title": short_title(doc.get("title"), "title"), "artifact_title": short_title(doc.get("artifact_title"), "artifact_title"),
               "run": doc.get("run"), "by": by, "at": now_iso()}
        with self.S.tx():
            self._need(tid)
            c = self.cycle(tid, int(n))
            if not c:
                raise PlanError(404, f"{tid} has no cycle {n}")
            if doc.get("run") and c.get("run") and doc["run"] != c["run"]:
                raise PlanError(409, f"cycle {n} of {tid} is run {c['run']}, not {doc['run']}")
            if c["state"] not in OPEN:
                raise PlanError(409, f"cycle {n} is {c['state']}; its hand-over was settled at {c.get('ended_at')}", handover=c.get("handover"))
            first = not c.get("handover")
            self.set_cycle(tid, c["n"], handover=rec, handover_at=rec["at"])
            self.log(tid, "handover", f"{by} handed over cycle {n}" + ("" if first else " again (replacing the earlier hand-over; the cycle is not settled yet)") + f": next {nx['action']}", by, n=c["n"], detail=rec)
        return {"ok": True, "task": tid, "cycle": int(n), "recorded": rec,
                "note": "recorded; signaller settles it with the run's terminal state before anything follows (complete the run's nodes to end the cycle)"}

    # ---- display titles (big_long_task p7 ex1) ------------------------------------------------------
    def set_display(self, tid, n, doc, by):
        """A task's short name (n None), or a cycle's fallback titles: work (what it does), result (what it achieved),
        artifact (the named link to its result). ponderer's plan `title` and hand-over `title`/`artifact_title` take
        precedence; these fill in for cycles that gave none. `source` says what the titles were drawn from."""
        with self.S.tx():
            t = self._need(tid)
            if n is None:
                d = dict(t.get("display") or {})
                if "name" in doc:
                    d["name"] = short_title(doc.get("name"), "name")
                d.update({"by": by, "at": now_iso()})
                self.set_task(tid, display=d)
                self.log(tid, "display", f"{by} set the task's short name: {d.get('name')}", by, detail=d)
                return d
            c = self.cycle(tid, int(n))
            if not c:
                raise PlanError(404, f"{tid} has no cycle {n}")
            d = dict(c.get("display") or {})
            for k in ("work", "result", "artifact"):
                if k in doc:
                    d[k] = short_title(doc.get(k), k)
            if not str(doc.get("source") or "").strip():
                raise PlanError(400, "source is required: which record the titles were drawn from")
            d.update({"source": str(doc["source"]).strip()[:300], "by": by, "at": now_iso()})
            self.set_cycle(tid, c["n"], display=d)
            self.log(tid, "display", f"{by} set cycle {n}'s display titles", by, n=c["n"], detail=d)
            return d

    def titles(self, c):
        """A cycle's titles: ponderer's own (the plan in force, the hand-over) first, then the recorded fallback."""
        d, ho = c.get("display") or {}, c.get("handover") or {}
        work = None
        if c.get("run"):
            revs = self.S.revisions(c["run"])
            work = short_title_or_none((revs[-1]["doc"] or {}).get("title")) if revs else None
        return {"work": work or d.get("work"), "result": ho.get("title") or d.get("result"), "artifact": ho.get("artifact_title") or d.get("artifact")}

    # ---- the dispatcher -------------------------------------------------------------------------
    # ---- "as soon as the cluster is free" ----------------------------------------------------------
    def cluster_work(self, tid):
        """What is in progress on the cluster other than task `tid`'s own cycles (and their long-task children), read from
        WFE's observation: a run with a queue job (any admission) or executing, stopping or due. Interrupted, held and
        not-started runs without a queue job are not work; warden's coordination runs are the admission itself.
        Also work in progress, whatever its run's situation: every open cycle (claimed, requested, running, incomplete) of
        another recurring task, and a plan held here whose actions are not all settled (an action released and waiting for
        signaller, being claimed, or delegated whose child has not ended), e.g. a long-task run awaiting-external.
        Returns a list of run keys (or `cycle:<task>/<n>` for another task's open cycle); raises WfeError when WFE cannot be read.
        fixes/longtask_board p1 (D11): the runs come from the shared background reading (wfe.WORK), never a call made here;
        a reading older than STALE_WORK seconds (or none) raises: the cluster's state is unknown, never free. Whether a
        child or a plan's run has ended is asked by name (wfe.ended_runs), not inferred from its absence."""
        obs, at, err = wfe.WORK.reading()
        if obs is None or at is None or time.time() - at > STALE_WORK:
            raise wfe.WfeError(f"the cluster's state is unknown: {'no reading of WFE yet' if at is None else 'the last reading of WFE is ' + str(round(time.time() - at)) + ' s old'}"
                               + (f" ({err})" if err else ""), code="stale")
        own = {r["run"] for r in self.S.rows("SELECT run FROM rtask_cycles WHERE task=? AND run IS NOT NULL", (tid,))}
        for p in self.S.plans():
            if p["run_key"] in own:
                for a in self.S.actions(p["run_key"]):
                    ch = a.get("child") or {}
                    if ch.get("run"):
                        own.add(f"{ch.get('workspace')}/{ch.get('workflow')}/{ch.get('run')}")
        busy = []
        ask = []
        for p in self.S.plans(active_only=True):
            if p["run_key"] in own:
                continue
            ask.append(p["run_key"])
            for a in self.S.actions(p["run_key"]):
                ch = a.get("child") or {}
                if a["state"] == "dispatched" and ch.get("run"):
                    ask.append(f"{ch.get('workspace')}/{ch.get('workflow')}/{ch.get('run')}")
        ended = wfe.ended_runs(ask) if ask else set()
        for t in self.tasks():                              # another task's open cycle is work, whatever its run's situation
            if t["id"] != tid:
                oc = self.open_cycle(t["id"])
                if oc and not (oc.get("run") and wfe.waits_on_person(oc["run"])):   # a cycle held only by a person uses no machine (new_long_task p2)
                    busy.append(f"cycle:{t['id']}/{oc['n']}")
        for p in self.S.plans(active_only=True):            # a plan held here with an action not yet settled
            if p["run_key"] in own or p["run_key"] in ended:
                continue
            for a in self.S.actions(p["run_key"]):
                ch = a.get("child") or {}
                ck = f"{ch.get('workspace')}/{ch.get('workflow')}/{ch.get('run')}" if ch.get("run") else None
                if (a["state"] == "claiming" or (a["state"] == "scheduled" and a.get("eligible_at"))
                        or (a["state"] == "dispatched" and ck not in ended and not wfe.waits_on_person(ck))):
                    busy.append(f"plan:{p['run_key']}")
                    break
        for r in obs.get("runs", []):
            i = r.get("identity") or {}
            key = f"{i.get('workspace')}/{i.get('workflow')}/{i.get('run')}"
            sit = r.get("situation")
            if key in own or (i.get("workspace") == "warden" and i.get("workflow") == "coordinate") or sit in ("completed", "cancelled"):
                continue
            if (((r.get("queue") or {}).get("job")) or sit in ("executing", "stopping", "due")) and key not in busy:
                busy.append(key)
        return busy

    def has_free_worker(self, tid):
        """workflow/new_long_task p3: "as soon as the cluster is free" means as soon as a worker is free. A worker is free
        when it is available (heartbeat), accepting new runs (its gate is open) and holds no open attempt outside the
        coordination and conversation lanes (warden's admissions and the conductor's turns are light). The work that
        holds no attempt yet (cluster_work's items not in any slot: a queued job, another task's open cycle between its
        attempts, a plan action in flight) is expected to take a worker each, so the task may go only when free workers
        outnumber it. A cycle whose child holds a slot counts twice (its worker and its pending item): conservative.
        Raises WfeError like cluster_work (unknown is never free). Returns (free, why)."""
        busy = self.cluster_work(tid)
        obs, _, _ = wfe.WORK.reading()
        held = set()
        idle = []
        for w in obs.get("workers", []):
            slots = [x for x in (w.get("slots") or []) if x.get("lane") not in ("coordination", "conversation")]
            for x in slots:
                uid = (x.get("uid") or "").split("#")[0]
                held.add(uid or f"{x.get('workspace')}/?/{x.get('run')}")
            if w.get("state") == "available" and w.get("accepting") and not slots:
                idle.append(w.get("id"))
        pending = [b for b in busy if b not in held]
        free = len(idle) > len(pending)
        why = f"free workers {', '.join(idle) or 'none'}; work without a worker yet: {len(pending)}" + (f" ({', '.join(pending[:4])})" if pending else "")
        return free, why

    def _free_turns(self):
        """Settle which free-waiting task may be claimed this tick: the cluster must have been free at two consecutive
        ticks (the first free observation is kept in memory; any busy or unreadable tick resets it); at most one task per
        tick, the one whose last cycle ended earliest first."""
        waiting = []
        for t in self.tasks():
            if t["state"] == "active" and (t.get("next") or {}).get("kind") == "free" and not self.open_cycle(t["id"]):
                last = self.cycle(t["id"], self._next_n(t["id"]) - 1) or {}
                waiting.append((last.get("ended_at") or last.get("claimed_at") or "", t["id"]))
        for tid in [k for k in self._free_since if k not in {w[1] for w in waiting}]:
            del self._free_since[tid]
        for tid in [k for k in self._free_unknown if k not in {w[1] for w in waiting}]:
            del self._free_unknown[tid]
        self._free_go = None
        for _, tid in sorted(waiting):
            try:
                free, _why = self.has_free_worker(tid)
                self._free_unknown.pop(tid, None)
            except wfe.WfeError as e:
                free = False
                self._free_unknown.setdefault(tid, (now_iso(), str(e)[:200]))
            if not free:
                self._free_since.pop(tid, None)
            elif tid not in self._free_since:
                self._free_since[tid] = now_iso()
            elif self._free_go is None:
                self._free_go = tid

    def tick(self):
        self._free_turns()
        for r in self.S.rows("SELECT * FROM rtask_cycles WHERE state='ended' AND runs IS NULL AND run IS NOT NULL ORDER BY updated_at DESC LIMIT 5"):
            self.ensure_runs(self.S._j(r, *J_CYCLE))      # earlier cycles, and those whose core could not be read when they ended
        for t in self.tasks():
            if t["state"] == "idle":
                continue
            try:
                self._tick(t)
            except wfe.WfeError as e:
                print(f"{now_iso()} recurring {t['id']}: {e}", flush=True)

    def _tick(self, t):
        tid = t["id"]
        oc = self.open_cycle(tid)
        if oc:
            if oc["state"] == "claimed":                   # committed: request it, or reconcile a lost answer with the same receipt
                self._request(t, oc)
                oc = self.cycle(tid, oc["n"])
            # idle_cost_watch p2: a running cycle's run is looked at every IDLE_SYNC s, not every pass: its end is
            # seen within that; a cycle just requested (its start) or incomplete, or a failed look, every pass.
            if oc["state"] in ("requested", "incomplete") or (oc["state"] == "running" and time.time() - self._synced.get((tid, oc["n"]), 0) >= IDLE_SYNC):
                self._sync(t, oc)
                if not (self.cycle(tid, oc["n"]) or {}).get("error"):
                    self._synced[(tid, oc["n"])] = time.time()
            return
        t = self.task(tid)
        if t["state"] != "active":
            return
        nx = t.get("next") or {}
        n = self._next_n(tid)
        due = None
        pend = [x for x in self.triggers(tid) if x["cycle"] == n and not x.get("result")]
        if pend:
            due = pend[0]
        elif nx.get("kind") == "time" and nx.get("at") and parse_time(nx["at"]) <= time.time():
            rc = f"trigger:{tid}:c{n}:time"                # the time trigger's own delivery, once
            with self.S.tx():
                self._trigger(tid, n, "time", rc, "signaller", {"at": nx["at"]})
            due = self.S._j(self.S.one("SELECT * FROM rtask_triggers WHERE receipt=?", (rc,)), "detail")
            if due.get("result"):
                due = None
        elif nx.get("kind") == "free" and self._free_go == tid:
            since = self._free_since.get(tid)
            rc = f"trigger:{tid}:c{n}:free"
            with self.S.tx():
                self._trigger(tid, n, "free", rc, "signaller", {"since": since})
            due = self.S._j(self.S.one("SELECT * FROM rtask_triggers WHERE receipt=?", (rc,)), "detail")
            if due.get("result"):
                due = None
            else:
                self.log(tid, "free", f"the cluster has been free since {since} (seen free at two consecutive ticks): cycle {n} is claimed", "signaller", n=n)
        elif nx.get("kind") == "event":
            ev = [x for x in self.triggers(tid) if x["cycle"] == n and (x.get("detail") or {}).get("event") == nx.get("event")]
            due = next((x for x in ev if not x.get("result")), None)
        if due:
            self._free_since.pop(tid, None)
            latest = self._read_latest(t)                  # once per cycle: the claim follows the manifest's latest accepted version
            c = self.claim(tid, n, due, latest)
            if c:
                self._request(self.task(tid), c)

    def claim(self, tid, n, trig, latest=None):
        """One transaction: the task is active, no cycle is open, `n` is the next number. Then the cycle exists with its
        pin, request body and receipt, and every pending delivery of its trigger is settled by this one claim."""
        with self.S.tx():
            t = self.task(tid)
            if not t or t["state"] != "active" or self.open_cycle(tid) or self._next_n(tid) != n:
                return None
            prev = self.cycle(tid, n - 1)
            pin = t["manifest"]
            follow = None
            if latest is not None:
                lat, why = latest
                if lat is None:
                    follow = f"cycle {n}: WFE could not be read for the latest accepted version of {pin['manifest']} ({why}); claimed on the current pin {pin['ref']}"
                elif not self._same_pin(lat, pin):
                    follow = (f"cycle {n} claimed on {lat['ref']} (accepted by {lat['accepted'].get('by')} at {lat['accepted'].get('at')}) in place of @v{pin['version']}; "
                              f"moved: {'; '.join(self._moved(pin, lat))}", {"from": pin, "to": lat})
                    self.set_task(tid, manifest=lat, adopted_from=n)
                    pin = lat
            if latest is not None and latest[0] is not None and self._same_pin(latest[0], pin) and latest[0].get("review_policy") != pin.get("review_policy"):
                self.set_task(tid, manifest=latest[0])     # the same version, its review policy read afresh (bound after adoption)
                pin = latest[0]
            receipt = f"rtask:{tid}:c{n}"
            # situation_aware_workflow p1: the cycle's context, frozen now and sent with every retry of its request
            ctx = {"task": tid, "n": n, "claim": receipt, **({"policy": pin["review_policy"]} if pin.get("review_policy") else {})}
            pending = self.S.rows("SELECT * FROM rtask_words WHERE task=? AND applied_from IS NULL ORDER BY id", (tid,))
            body = self.request_text(t, n, prev, pin, pending)
            cause = {"trigger": trig.get("receipt"), "kind": trig.get("kind"), "by": trig.get("by"), "at": trig.get("at"), "note": t.get("note")}
            at = now_iso()
            self.db.execute("""INSERT INTO rtask_cycles(task,n,state,manifest,receipt,request,cause,placement,predecessor,claimed_at,created_at,updated_at,profiles,cycle_context)
                               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                            (tid, n, "claimed", _dump(pin), receipt, body, _dump(cause), _dump(PLACEMENT), (prev or {}).get("run"), at, at, at, _dump(t.get("profiles")) if t.get("profiles") else None, _dump(ctx)))
            for w in pending:
                self.db.execute("UPDATE rtask_words SET applied_from=? WHERE id=? AND applied_from IS NULL", (n, w["id"]))
            self.db.execute("UPDATE rtask_triggers SET result=?, settled_at=? WHERE task=? AND cycle=? AND result IS NULL",
                            (f"claimed cycle {n} (receipt {receipt})", at, tid, n))
            self.set_task(tid, next={"kind": "cycle", "cycle": n, "text": f"cycle {n} is open"}, owner="ponderer", note=None)
            if isinstance(follow, tuple):
                self.log(tid, "follow", follow[0], "signaller", n=n, detail=follow[1], at=at)
            elif follow:
                self.log(tid, "follow", follow, "signaller", n=n, at=at)
            self.log(tid, "claim", f"cycle {n} claimed (receipt {receipt}) on {pin['ref']}; review {policy_words(pin.get('review_policy'))}; trigger {trig.get('receipt')}", "signaller", n=n, at=at, detail={"cycle": ctx})
        return self.cycle(tid, n)

    def request_text(self, t, n, prev, pin, words=()):
        tid = t["id"]
        lines = [f"[Recurring task {tid}, cycle {n} (signaller). {t['title']}]", "",
                 f"Objective of the recurring task: {t['objective']}", "",
                 f"This run is cycle {n} of the recurring task `{tid}`, which serves {t['person']}. The task outlives this run; its page is {self.url(tid)}. "
                 f"The accepted manifest `{pin['ref']}` (catalog {pin['commit'][:12]}, sha256 {pin['sha256'][:12]}…) is given to this run as manifest.md: "
                 "it says what this cycle may decide on the spot and what is reserved for the person. Do one cycle's worth of work under it.", "",
                 f"Review of this cycle under {pin['ref']}: {policy_words(pin.get('review_policy'))}. WFE gives this run and every delegation from it the cycle context "
                 "(task, cycle, manifest, policy) and applies it to routine reviews; a point the manifest reserves for the person is recorded with agdev core run reserve.", ""]
        if prev:
            ho = prev.get("handover") or {}
            lines += [f"Previous cycle: {prev['n']}, run {prev.get('run') or '—'} ({prev['state']}).",
                      f"Its outcome: {prev.get('outcome') or ho.get('outcome') or 'none recorded'}",
                      f"Its artifact: {json.dumps(prev.get('artifact') or ho.get('artifact'), ensure_ascii=False) if (prev.get('artifact') or ho.get('artifact')) else 'none recorded'}",
                      f"Its proposed next step: {json.dumps(prev.get('proposed') or ho.get('next'), ensure_ascii=False) if (prev.get('proposed') or ho.get('next')) else 'none recorded'}",
                      f"Its open question: {ho.get('open_question') or 'none'}",
                      "Build on that work: read its result before deciding what this cycle does.", ""]
        else:
            lines += ["This is the first cycle: there is no earlier result.", ""]
        for w in words:
            lines += [f"The person's words about this task as a whole (given {w['given']}, by {w['by']}, from {w['source'] or 'an unnamed source'}):", "", w["words"], ""]
        if words:
            lines += ["Plan this cycle by those words where the accepted manifest allows; where they go beyond it (a new direction, a changed objective), "
                      "do what the manifest allows and draft a new version of the manifest for the person to accept, and say which in the hand-over.", ""]
        if t.get("note"):
            lines += [f"The owner's note for this cycle: {t['note']}", ""]
        lines += ["At the end of this cycle, before completing the run's last node, hand the cycle over (once; again only to correct it):",
                  f"  tools/schedule cycle-end --task {tid} --cycle {n} --outcome '<what this cycle achieved>' --artifact '<link to the result or evidence>' \\",
                  "      --title '<what it achieved, a short Japanese title the owner reads at a glance>' --artifact-title '<the link's name, e.g. 対戦リプレイを開く>' \\",
                  "      (--next continue --in <10m|2h|1d> | --next continue --at <ISO time> | --next continue --event <name> | --next continue --when-free | --next await --decision '<what>' --who <person> | --next finish --reason '<why>') [--question '<open question>']",
                  "Give this cycle's plan a `title` too: the work in a short Japanese line (at most 40 characters, e.g. マップエディタを改善する), shown on the owner's dashboard.",
                  "Propose a time only when the manifest or the work gives a reason to wait; when the person asked for the free pace (manifest or words), propose --when-free.",
                  "The next step is your proposal under the manifest; signaller applies it only after this run has completed, and the owner may pause or end the task at any time."]
        return "\n".join(lines) + "\n"

    def _request(self, t, c):
        tid, n = t["id"], c["n"]
        prev = self.cycle(tid, n - 1)
        with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False) as f:
            f.write(c["request"])                         # the stored body: a retry sends the same request under the same receipt
            path = f.name
        args = ["request", WF, "--workspace", WS, "--request", path, "--requester", "signaller",
                "--entrusted-by", f"note:recurring task {tid} cycle {n}, for {t['person']} (signaller; {self.url(tid)})",
                "--on-behalf-of", t["person"], "--manifest", c["manifest"]["ref"], "--receipt", c["receipt"], "--json"]
        args += profile_args(tid, c.get("profiles"))        # ultracheap_task p1: the profiles frozen at the claim, the same on every retry
        if c.get("cycle_context"):                            # situation_aware_workflow p1: the cycle context frozen at the claim
            args += ["--cycle", json.dumps(c["cycle_context"], ensure_ascii=False)]
        if prev and prev.get("run"):
            args += ["--predecessor", "/".join(prev["run"].split("/")[1:])]
        try:
            rc, out, err = wfe.cli(args)
        finally:
            os.unlink(path)
        if rc != 0:
            text = (err or out).strip()[:1200]
            transient = any(x in text for x in wfe.TRANSIENT) or "ECONN" in text or "fetch failed" in text
            self.set_cycle(tid, n, error=text, tries=c["tries"] + 1)
            if not transient and c["tries"] >= 4:
                with self.S.tx():
                    self.set_cycle(tid, n, state="failed", ended_at=now_iso(), missing={"what": "the cycle's run", "why": text, "who": t["person"]})
                    self.set_task(tid, owner=t["person"], next={"kind": "incident", "cycle": n, "text": f"cycle {n} could not be requested: {text[:300]}", "who": t["person"]})
                    self.log(tid, "request-failed", f"WFE refused cycle {n}'s request five times: {text[:500]}", "signaller", n=n)
            return
        try:
            res = json.loads(out)
        except ValueError:
            self.set_cycle(tid, n, error=f"unreadable answer: {out[:400]}", tries=c["tries"] + 1)
            return
        ref = res.get("ref") or {}
        run_key = f"{WS}/{ref.get('workflow') or WF}/{ref.get('run')}"
        with self.S.tx():
            cur = self.cycle(tid, n)
            if cur["state"] != "claimed":
                return
            self.set_cycle(tid, n, state="requested", run=run_key, job=str((res.get("job") or {}).get("id") or ""), requested_at=now_iso(), error=None)
            self.log(tid, "requested", f"cycle {n} requested: {run_key}" + (" (the same receipt found the run already made)" if res.get("duplicate") else ""),
                     "signaller", n=n, detail={"receipt": c["receipt"], "run": run_key, "duplicate": bool(res.get("duplicate"))})

    def observe(self, run_key, cache=4):
        hit = self._obs.get(run_key)
        if hit and time.time() - hit[0] < cache:
            return hit[1]
        ws, wf, run = run_key.split("/")
        o = wfe.observe(ws, wf, run)
        proc = o.get("process") or {}
        q = (o.get("queue") or {}).get("job") or {}
        ex = o.get("execution") or {}
        v = {"at": now_iso(), "situation": o.get("situation"), "execution": ex.get("state"), "active": ex.get("active") or [],
             "waiting": o.get("waiting"), "hold": o.get("hold"), "progress": o.get("progress"), "attempt_open": bool((o.get("attempts") or {}).get("open")),
             "attempts": (o.get("attempts") or {}).get("count"), "worker": proc.get("host") if proc.get("state") != "ended" else None, "last_host": proc.get("host"),
             "queue": {"state": q.get("state"), "admission": q.get("admission"), "defer_until": q.get("deferUntil"), "reconsider": q.get("reconsider"), "worker": q.get("worker")} if q else None,
             "recoveries": o.get("recoveries") or [], "updated": o.get("updated")}
        self._obs[run_key] = (time.time(), v)
        return v

    def _sync(self, t, c):
        """Reconcile an open cycle with its run: a terminal run plus the hand-over settles the cycle and applies the next step."""
        tid, n = t["id"], c["n"]
        try:
            o = self.observe(c["run"], cache=0)
        except wfe.WfeError as e:
            self.set_cycle(tid, n, error=f"the run could not be observed: {str(e)[:300]}")
            return
        self.set_cycle(tid, n, observed=o, run_state=o["situation"], error=None)
        sit = o["situation"]
        if c["state"] == "requested" and sit not in ("not-started",):
            self.set_cycle(tid, n, state="running")
        if sit not in ("completed", "cancelled"):
            return
        ho = c.get("handover")
        if not ho:                                        # the run's folder is the fallback: tools/schedule writes handover.json there too
            ws, wf, run = c["run"].split("/")
            raw = wfe.run_file(ws, wf, run, "handover.json")
            if raw:
                try:
                    d = json.loads(raw)
                    if int(d.get("cycle") or n) == n and d.get("task", tid) == tid:
                        ho = {"outcome": str(d.get("outcome") or "").strip(), "artifact": d.get("artifact"), "next": parse_next(d), "open_question": d.get("open_question"),
                              "title": short_title_or_none(d.get("title")), "artifact_title": short_title_or_none(d.get("artifact_title")),
                              "run": c["run"], "by": "ponderer (handover.json in the run folder)", "at": now_iso()}
                        if not ho["outcome"] or not ho["artifact"]:
                            ho = None
                except (ValueError, PlanError, TypeError):
                    ho = None
        with self.S.tx():
            cur = self.cycle(tid, n)
            t = self.task(tid)
            if cur["state"] not in OPEN:
                return
            if sit == "cancelled" and not ho:
                self.set_cycle(tid, n, state="cancelled", ended_at=now_iso(), run_state=sit,
                               missing={"what": "a hand-over (the run was cancelled before it gave one)", "who": t["person"]})
                if t["state"] != "ended":
                    self.set_task(tid, owner=t["person"], next={"kind": "decision", "cycle": n, "who": t["person"],
                                                               "text": f"cycle {n}'s run was cancelled without a hand-over: start the next cycle or end the task"})
                self.log(tid, "cycle-cancelled", f"cycle {n}'s run {c['run']} was cancelled; nothing follows until {t['person']} decides", "signaller", n=n)
                return
            if not ho:
                if cur["state"] != "incomplete":
                    miss = {"what": "the cycle's hand-over: its outcome, an artifact or evidence link, and the proposed next step",
                            "who": f"ponderer (tools/schedule cycle-end --task {tid} --cycle {n} …, or the run's handover.json), or {t['person']} on the task page",
                            "since": now_iso(), "run_state": sit}
                    self.set_cycle(tid, n, state="incomplete", run_state=sit, missing=miss)
                    if t["state"] != "ended":
                        self.set_task(tid, owner=miss["who"], next={"kind": "handover", "cycle": n, "text": f"cycle {n}'s run has {sit} without a hand-over; nothing follows until it is given", "who": miss["who"]})
                    self.log(tid, "handover-missing", f"cycle {n}'s run {c['run']} has {sit} and gave no hand-over: what is missing and who can give it is shown; the wait is kept across restarts", "signaller", n=n, detail=miss)
                return
            self.set_cycle(tid, n, state="ended", ended_at=now_iso(), run_state=sit, handover=ho, handover_at=cur.get("handover_at") or ho["at"],
                           outcome=ho["outcome"], artifact=_dump(ho["artifact"]) if not isinstance(ho["artifact"], str) else ho["artifact"], proposed=ho["next"], missing=None)
            self.log(tid, "cycle-ended", f"cycle {n} settled: run {c['run']} {sit}; next proposed: {ho['next']['action']}", "signaller", n=n, detail={"handover": ho})
            self._apply_next(self.task(tid), n, ho["next"])
        self.ensure_runs(self.cycle(tid, n), wait=0)      # outside the transaction: the core is read once, when the cycle ends

    def _apply_next(self, t, n, nx):
        tid = t["id"]
        if t["state"] == "ended":
            self.log(tid, "next-ignored", f"cycle {n} proposed {nx['action']}; the task has ended, so nothing follows", "signaller", n=n)
            return
        paused = t["state"] == "paused"
        if nx["action"] == "continue" and nx.get("free"):
            nxt = {"kind": "free", "cycle": n + 1, "text": f"cycle {n + 1} as soon as the cluster is free", "why": nx.get("why")}
            self.set_task(tid, next=nxt, owner=t["person"] if paused else "signaller")
        elif nx["action"] == "continue":
            nxt = {"kind": "time", "at": nx["at"], "cycle": n + 1, "text": f"cycle {n + 1} at {nx['at']}" + (f" ({nx['from']} after cycle {n}'s hand-over)" if nx.get("from") else ""), "why": nx.get("why")} if nx.get("at") \
                else {"kind": "event", "event": nx["event"], "cycle": n + 1, "text": f"cycle {n + 1} when event {nx['event']} is delivered", "why": nx.get("why")}
            self.set_task(tid, next=nxt, owner=t["person"] if paused else "signaller")
        elif nx["action"] == "await":
            self.set_task(tid, next={"kind": "decision", "cycle": n + 1, "who": nx["who"], "text": nx["decision"], **({"who_given": nx["who_given"]} if nx.get("who_given") else {})}, owner=nx["who"])
        elif paused:                                       # the owner holds the task: the proposal waits for resume (or end)
            self.set_task(tid, next={"kind": "finish", "cycle": n, "reason": nx["reason"], "text": f"ponderer proposes to finish after cycle {n}: {nx['reason']} (applied when resumed)"}, owner=t["person"])
        else:
            self.set_task(tid, state="ended", owner=None, next={"kind": "ended", "text": f"ponderer finished the task after cycle {n}: {nx['reason']}"},
                          ended={"by": "ponderer", "at": now_iso(), "reason": nx["reason"], "after_cycle": n})
        self.log(tid, "next", f"after cycle {n}: {self.task(tid)['next']['text']}" + (" (the task is paused: nothing is claimed until it is resumed)" if paused else ""), "signaller", n=n)

    # ---- what the owner sees ---------------------------------------------------------------------
    def live(self, c):
        """The open cycle's run as observed now, or the last observation and its age when it cannot be read."""
        try:
            o = self.observe(c["run"])
            return {**o, "live": True}
        except wfe.WfeError as e:
            last = c.get("observed") or {}
            age = round(time.time() - parse_time(last["at"])) if last.get("at") else None
            return {**last, "live": False, "unreadable": str(e)[:300], "age_seconds": age}

    def work(self, run_key, plan_actions):
        """Who is doing what for the cycle right now: the ponderer run's own attempt, or a child it requested."""
        out = []
        for a in plan_actions:
            ch = a.get("child") or {}
            if a["state"] not in ("claiming", "dispatched") or not ch.get("run"):
                if a["state"] in ("scheduled", "claiming"):
                    out.append({"action": a["id"], "recipient": a["recipient"], "state": a["state"], "requires": a.get("worker"), "text": a.get("note") or f"scheduled ({json.dumps(a.get('trigger'))})"})
                continue
            row = {"action": a["id"], "recipient": a["recipient"], "state": a["state"], "requires": a.get("worker"),   # ch-0012 p2: the action's required worker (None: none)
                   "child": f"{ch.get('project') or ch.get('workspace')}/{ch['workflow']}/{ch['run']}",
                   "child_url": wfe.run_url(ch["workspace"], ch["workflow"], ch["run"])}
            try:
                o = self.observe(f"{ch['workspace']}/{ch['workflow']}/{ch['run']}")
                row.update(situation=o["situation"], worker=o["worker"] or (o.get("queue") or {}).get("worker"), progress=o.get("progress"), waiting=o.get("waiting"),
                           queue=o.get("queue"), hold=o.get("hold"), observed_at=o["at"])
            except wfe.WfeError as e:
                row["unreadable"] = str(e)[:200]
            out.append(row)
        return out

    def phase(self, t, oc, live, work):
        """Which of the owner's cases this is: working, between cycles, a question, paused, a recovery incident, idle, ended."""
        nx = t.get("next") or {}
        if t["state"] == "ended":
            return "ended", "ended — " + (nx.get("text") or "")
        if t["state"] == "idle":
            return "idle", "idle — created, waiting for an explicit start"
        if oc and oc["state"] in ("incomplete", "failed"):
            return "incident", nx.get("text") or f"cycle {oc['n']} is {oc['state']}"
        if oc:
            hold = (live or {}).get("hold") or {}
            sit = (live or {}).get("situation")
            resp = str(((live or {}).get("waiting") or {}).get("responsible") or "")
            # failure_farming p2: a hold handed to a person is a question to them, not a recovery.
            handed = [h for h in [hold, *((w.get("hold") or {}) for w in work)] if h.get("handoff")]
            if handed:
                ho = handed[0]["handoff"]
                return ("paused" if t["state"] == "paused" else "question"), f"needs a person: cycle {oc['n']} waits for {ho.get('to')} — {ho.get('needs')}"
            if hold.get("kind") in ("interrupted", "unknown") or sit in ("interrupted", "unknown") or any((w.get("hold") or {}).get("kind") in ("interrupted", "unknown") for w in work):
                return ("paused" if t["state"] == "paused" else "incident"), f"recovery: cycle {oc['n']}'s run or its worker is held ({hold.get('kind') or sit}); Observer assigns recovery"
            asked = [w for w in work if str((w.get("waiting") or {}).get("responsible") or "").startswith("person:")]
            if sit == "awaiting-person" or resp.startswith("person:") or asked:
                who = resp.split(":", 1)[1] if resp.startswith("person:") else str((asked[0].get("waiting") or {}).get("responsible", "")).split(":", 1)[-1] if asked else t["person"]
                return ("paused" if t["state"] == "paused" else "question"), f"question: cycle {oc['n']} waits for {who}"
            if t["state"] == "paused":
                return "paused", f"paused — cycle {oc['n']} is in flight ({sit or oc['state']}); no further cycle is claimed"
            return "working", f"working — cycle {oc['n']} ({sit or oc['state']})"
        if t["state"] == "paused":
            return "paused", "paused — no cycle is open; nothing is claimed until it is resumed" + (f" (then: {nx.get('text')})" if nx.get("text") else "")
        if nx.get("kind") == "decision":
            return "question", f"question: {nx.get('who')} decides — {nx.get('text')}"
        if nx.get("kind") in ("handover", "incident"):
            return "incident", nx.get("text")
        if nx.get("kind") in ("time", "event", "free"):
            return "between", f"between cycles — {nx.get('text')}"
        return "working", nx.get("text") or "about to request the next cycle"

    def delay(self, t, oc, live, work):
        """Where the time goes now: the task's trigger, coordination (warden), the worker, a person, recovery or a missing hand-over."""
        nx = t.get("next") or {}
        if not oc:
            if t["state"] == "paused":
                return {"source": "owner", "text": "paused by the owner"}
            if nx.get("kind") in ("time", "event", "free"):
                return {"source": "trigger", "text": nx.get("text")}
            if nx.get("kind") == "decision":
                return {"source": "person", "text": f"{nx.get('who')}: {nx.get('text')}"}
            return {"source": "none", "text": nx.get("text")}
        if oc["state"] in ("incomplete", "failed"):
            return {"source": "handover", "text": (oc.get("missing") or {}).get("what") or oc["state"], "who": (oc.get("missing") or {}).get("who")}
        for o, link in [(live, wfe.run_url(WS, WF, oc["run"].split("/")[2]) if oc.get("run") else None)] + [(w, w.get("child_url")) for w in work]:
            q = (o or {}).get("queue") or {}
            if q.get("admission") in ("awaiting", "deferred"):
                return {"source": "coordination", "text": ("deferred by warden" + (f" until {q['defer_until']}" if q.get("defer_until") else "") if q["admission"] == "deferred" else "awaiting warden's admission decision"),
                        "reconsider": q.get("reconsider"), "link": link}
        if (live or {}).get("situation") == "awaiting-person" or any(str((w.get("waiting") or {}).get("responsible") or "").startswith("person:") for w in work):
            return {"source": "person", "text": "a question to a person"}
        if any((w.get("hold") or {}).get("kind") in ("interrupted", "unknown") for w in work) or ((live or {}).get("hold") or {}).get("kind") in ("interrupted", "unknown"):
            return {"source": "recovery", "text": "an interrupted attempt awaits recovery"}
        return {"source": "worker", "text": "the work is being done"}

    def _manifest_view(self, t):
        pin = t["manifest"]
        m = dict(pin)
        lat = self.accepted_latest(pin["manifest"]) if t["state"] != "ended" else None
        if lat:
            m["accepted_latest"] = {"ref": lat["ref"], "version": lat["version"], "by": lat["accepted"].get("by"), "at": lat["accepted"].get("at")}
            if not self._same_pin(lat, pin):
                m["pending"] = f"v{lat['version']} accepted, applies from cycle {self._next_n(t['id'])}"
        return m

    def view(self, tid, plan_actions=lambda run_key: []):
        t = self._need(tid)
        cycles = self.cycles(tid)
        oc = next((c for c in reversed(cycles) if c["state"] in OPEN), None)
        live = self.live(oc) if oc and oc.get("run") else None
        work = self.work(oc["run"], plan_actions(oc["run"])) if oc and oc.get("run") else []
        ph, phase_text = self.phase(t, oc, live, work)
        rows = []
        for c in cycles:
            art = c.get("artifact")
            try:
                art = json.loads(art) if isinstance(art, str) and art.startswith("[") else art
            except ValueError:
                pass
            run = c.get("run")
            runs = self.ensure_runs(c)
            rows.append({"n": c["n"], "state": c["state"], "manifest": c["manifest"]["ref"], "manifest_commit": c["manifest"]["commit"], "manifest_sha256": c["manifest"]["sha256"],
                         "receipt": c["receipt"], "cause": c.get("cause"), "placement": c.get("placement"), "predecessor": c.get("predecessor"), "profiles": c.get("profiles"), "cycle_context": c.get("cycle_context"),
                         "run": run, "runs": runs, "run_url": wfe.run_url(WS, WF, run.split("/")[2]) if run else None, "plan_url": f"{self.public}/task/{run}" if run else None,
                         "claimed_at": c["claimed_at"], "requested_at": c.get("requested_at"), "ended_at": c.get("ended_at"), "run_state": c.get("run_state"),
                         "outcome": c.get("outcome") or (c.get("handover") or {}).get("outcome"), "artifact": art or (c.get("handover") or {}).get("artifact"),
                         "proposed": c.get("proposed") or (c.get("handover") or {}).get("next"), "open_question": (c.get("handover") or {}).get("open_question"),
                         "titles": self.titles(c),
                         "handover_at": c.get("handover_at"), "missing": c.get("missing"), "error": c.get("error"), "request": c["request"]})
        last = next((r for r in reversed(rows) if r["outcome"]), None)
        looked, since_looked = self.looked(tid)
        return {"id": tid, "core_origin": wfe.CORE_ORIGIN, "url": self.url(tid), "title": t["title"], "name": (t.get("display") or {}).get("name"), "objective": t["objective"], "person": t["person"], **({"person_given": t["person_given"]} if t.get("person_given") else {}), "label": t.get("label"), "state": t["state"],
                "manifest": self._manifest_view(t), "profiles": t.get("profiles"), "adopted_from": t["adopted_from"], "next": self.next_view(tid, t.get("next")), "owner": t.get("owner"), "note": t.get("note"), "ended": t.get("ended"),
                "created": {"by": t["created_by"], "at": t["created_at"]}, "phase": ph, "phase_text": phase_text,
                "open_cycle": oc["n"] if oc else None, "open_run": oc.get("run") if oc else None, "run": self.run_info(t, oc), "live": live, "work": work, "delay": self.delay(t, oc, live, work),
                "last_outcome": last, "looked": looked, "since_looked": since_looked, "words": self.words(tid), "cycles": rows, "triggers": self.triggers(tid), "history": self.history(tid), "at": now_iso()}
