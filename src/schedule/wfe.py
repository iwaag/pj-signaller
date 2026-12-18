"""The schedule service's only way to WFE: reads over the core's HTTP API, effects through the
`agdev core` CLI with a receipt (so a repeated delivery is one record). Stdlib only."""
import json, os, re, subprocess, time, tempfile, urllib.error, urllib.parse, urllib.request

_core_env = (os.environ.get("AGDEV_CORE_URL") or "").strip()
if not _core_env:
    raise SystemExit("AGDEV_CORE_URL is not set: the schedule service needs the core's address from it (no default)")
CORE = _core_env.rstrip("/")
_u = urllib.parse.urlparse(CORE)
CORE_ORIGIN = f"{_u.scheme}://{_u.netloc}"   # the core as a browser opens it, without a path
# The installed `agdev` (agdev_core_redesign p6): AGDEV_BIN names it, else PATH; built-ins take `core` first.
AGDEV = [os.environ.get("AGDEV_BIN") or "agdev", "core"]
BY = "signaller"


class WfeError(Exception):
    def __init__(self, message, code=None, transient=False):
        super().__init__(message)
        self.code, self.transient = code, transient


def api(path, timeout=20):
    url = f"{CORE}/api/{path.lstrip('/')}"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")[:500]
        raise WfeError(f"GET {url}: {e.code} {body}", code=f"http-{e.code}", transient=e.code >= 500)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
        raise WfeError(f"GET {url}: {e}", code="unreachable", transient=True)


def q(s):
    return urllib.parse.quote(s, safe="")


# ---- the installation's one person, and who is an agent (expo p1 ex3) --------------------------------
AGENTS = {"signaller", "ponderer", "warden", "curator", "summoner", "omni-agent", "omni", "autolab", "coordination", "observer"}
_person = {"at": 0.0, "v": None}
_idents = {"at": 0.0, "v": set()}


def the_person():
    """The installation's person, from the core: GET /api/person → {person}; until that route exists, the person of
    the latest conversation. Cached ~60 s; the last known value (or None) when the core cannot say."""
    if time.time() - _person["at"] < 60:
        return _person["v"]
    v = None
    try:
        v = str((api("person", timeout=8) or {}).get("person") or "").strip() or None
    except WfeError:
        try:
            cs = api("conversations?limit=1", timeout=8)
            first = (cs.get("conversations") or [{}])[0] if isinstance(cs, dict) else (cs or [{}])[0]
            v = str((cs.get("person") if isinstance(cs, dict) else None) or first.get("person") or "").strip() or None
        except (WfeError, IndexError, AttributeError, TypeError):
            v = None
    _person.update(at=time.time(), v=v or _person["v"])
    return _person["v"]


def _names(x, out):
    if isinstance(x, str):
        out.add(x)
    elif isinstance(x, list):
        for i in x:
            _names(i, out)
    elif isinstance(x, dict):
        for k in ("id", "name", "project", "workspace"):
            if isinstance(x.get(k), str):
                out.add(x[k])
        for k in ("services", "workspaces", "projects"):
            if isinstance(x.get(k), (list, dict)):
                _names(list(x[k].keys()) if isinstance(x[k], dict) else x[k], out)


def agent_names():
    """Agent identities: the fixed ones and every registered project (services, workspaces), cached ~60 s."""
    if time.time() - _idents["at"] > 60:
        names = set()
        for path in ("services", "workspaces"):
            try:
                _names(api(path, timeout=8), names)
            except WfeError:
                pass
        _idents.update(at=time.time(), v={n.lower() for n in names} or _idents["v"])
    return AGENTS | _idents["v"]


def is_agent(name):
    first = re.split(r"[\s(:,]", str(name or "").strip(), 1)[0].lower()
    return bool(first) and (first in agent_names() or first.endswith("-agent") or first.startswith("agent"))


def as_person(name):
    """(name to keep, name as given or None): a name that is not an agent identity is the person."""
    name = str(name or "").strip()
    per = the_person()
    if not name or not per or is_agent(name) or name == per:
        return name, None
    return per, name


def run_view(ws, wf, run):
    """{record, revisions, ...} of one run."""
    return api(f"workspaces/{q(ws)}/runs/{q(wf)}/{q(run)}")


def delegations(ws, wf, run):
    return api(f"workspaces/{q(ws)}/runs/{q(wf)}/{q(run)}/delegations").get("delegations", [])


def run_file(ws, wf, run, path):
    try:
        r = api(f"workspaces/{q(ws)}/runs/{q(wf)}/{q(run)}/file?path={q(path)}")
    except WfeError:
        return None
    for k in ("text", "content", "body"):
        if isinstance(r.get(k), str):
            return r[k]
    return None


# ---- the work in progress, read in the background (fixes/longtask_board p1, D11) ----------------
# One reader for the board, the free check and anything else that asks "what is in progress":
# WFE's `view=work` of its shared observation, every READ_EVERY seconds. Nobody waits on WFE inline:
# they read the last reading and its age.
class WorkReader:
    READ_EVERY, MAX_AGE, TIMEOUT = 15, 30, 20

    def __init__(self):
        import threading
        self._lock = threading.Lock()
        self.doc, self.at, self.error, self.error_since, self._thread = None, None, None, None, None

    def start(self):
        import threading
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, daemon=True, name="wfe-work-reader")
            self._thread.start()

    def _loop(self):
        while True:
            self.read_now()
            coordination_decisions(time.time())
            time.sleep(self.READ_EVERY)

    def read_now(self):
        try:
            doc = api(f"observe?view=work&maxAge={self.MAX_AGE}", timeout=self.TIMEOUT)
            age = float(((doc.get("snapshot") or {}).get("ageSeconds")) or 0)
            with self._lock:
                self.doc, self.at, self.error, self.error_since = doc, time.time() - age, None, None
        except WfeError as e:
            with self._lock:
                self.error = str(e)[:300]
                self.error_since = self.error_since or time.time()

    def reading(self):
        """(document or None, the time its facts were computed (epoch) or None, the last error or None)."""
        with self._lock:
            return self.doc, self.at, self.error


WORK = WorkReader()
_ended = {}


def ended_runs(keys, cache=30):
    """Which of these runs ("<ws>/<wf>/<run>") have ended (completed or cancelled), each asked for by name
    (a settled run is absent from the default observation, so absence says nothing). Cached `cache` s per run;
    raises WfeError when WFE cannot be read."""
    now, out, ask = time.time(), set(), []
    for k in sorted(set(keys)):
        hit = _ended.get(k)
        if hit and now - hit[0] < cache:
            if hit[1]:
                out.add(k)
        else:
            ask.append(k)
    if ask:
        qs = "&".join("run=" + q("{}:{}/{}".format(*k.split("/", 2))) for k in ask)
        found = {}
        for r in api(f"observe?{qs}&terminal=1").get("runs", []):
            i = r.get("identity") or {}
            # A deleted run (agdevworld fixes/longtask_board p3) was finished: its folder went after its keep.
            found[f"{i.get('workspace')}/{i.get('workflow')}/{i.get('run')}"] = r.get("situation") in ("completed", "cancelled") or (r.get("source") or {}).get("state") == "deleted"
        for k in ask:
            _ended[k] = (now, found.get(k, False))
            if found.get(k):
                out.add(k)
    return out


def observe(ws, wf, run):
    """The observation of one run (docs/observation.md): situation, hold, attempts, recoveries, queue, whose move it is."""
    runs = api(f"observe?run={q(f'{ws}:{wf}/{run}')}&terminal=1").get("runs", [])
    for r in runs:
        i = r.get("identity") or {}
        if i.get("workflow") == wf and i.get("run") == run and i.get("workspace") == ws:
            return r
    raise WfeError(f"the observation does not list {ws}:{wf}/{run}", code="not-observed")



_held = {}


def waits_on_person(key, cache=15, depth=0):
    """Whether run "<ws>/<wf>/<run>" only waits for a person (workflow/new_long_task p2): its wait, followed through
    delegations (`delegation:<child>`) and external holds on a run (`external:<ws>/<wf>/<run> …`), ends at
    `person:<name>`, and nothing on the way has a queue job or is executing. Such a run uses no machine; the cluster
    is free of it. Cached `cache` s per run; False when WFE cannot say (unknown is never free)."""
    hit = _held.get(key)
    if hit and time.time() - hit[0] < cache:
        return hit[1]
    held = False
    try:
        ws, wf, run = key.split("/", 2)
        r = observe(ws, wf, run.split("#")[0])
        resp = ((r.get("waiting") or {}).get("responsible") or "")
        busy = (r.get("queue") or {}).get("job") or r.get("situation") in ("executing", "stopping", "due")
        if not busy and depth < 5:
            if resp.startswith("person:"):
                held = True
            elif resp.startswith("delegation:") or resp.startswith("external:"):
                ref = resp.split(":", 1)[1].strip().split()[0].split("#")[0] if resp.split(":", 1)[1].strip() else ""
                if ref.count("/") == 2:
                    held = waits_on_person(ref, cache, depth + 1)
    except (WfeError, ValueError):
        held = False
    _held[key] = (time.time(), held)
    return held


def current_revision(record):
    revs = record.get("definition", {}).get("revisions") or []
    return revs[-1]["revision"] if revs else "r1"


def effective_nodes(record):
    d = record.get("definition", {})
    revs = d.get("revisions") or []
    eff = (revs[-1].get("effective") if revs else None) or d.get("effective") or {}
    return eff.get("nodes", {})


def run_url(ws, wf, run):
    return f"{CORE}/#/ws/{q(ws)}/run/{q(wf)}/{q(run)}"


def cli(args, timeout=180):
    """Run `agdev core …` outside any attempt. Returns (rc, stdout, stderr)."""
    env = {k: v for k, v in os.environ.items() if k not in ("WFE_ATTEMPT", "AGDEV_WORKSPACE", "AGDEV_PROJECT_WORKSPACE")}
    try:
        p = subprocess.run([*AGDEV, *args], capture_output=True, text=True, timeout=timeout, env=env, cwd=os.path.expanduser("~"))
    except (subprocess.TimeoutExpired, OSError) as e:
        raise WfeError(f"agdev core {' '.join(args[:3])}: {e}", code="cli", transient=True)
    return p.returncode, p.stdout, p.stderr


TRANSIENT = ("attempt-required", "attempt-stale", "locked", "busy", "ECONNREFUSED", "timed out", "is executing this run")


def effect(args):
    """An effect that must succeed or say why. Raises WfeError (transient when a retry may pass)."""
    rc, out, err = cli(args)
    if rc == 0:
        return out
    text = (err or out).strip()
    raise WfeError(text[:1500], code="refused", transient=any(t in text for t in TRANSIENT))


def start_node(ws, wf, run, node, receipt):
    return effect(["run", "start", f"{wf}/{run}", node, "--workspace", ws, "--by", BY, "--receipt", receipt])


def dispatch(ws, wf, run, node, request_text, receipt, run_profile=None, worker=None):
    """run_profile (agdev_core_redesign p12): the child's own execution profile; passed only when set.
    worker (ch-0012 p2): the worker the child must run on, `--node <worker>`; passed only when named.
    The graph node stays positional."""
    with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False) as f:
        f.write(request_text)
        path = f.name
    try:
        return effect(["delegate", "request", f"{wf}/{run}", node, "--request", path, "--workspace", ws, "--by", BY, "--receipt", receipt]
                      + (["--run-profile", run_profile] if run_profile else []) + (["--node", worker] if worker else []))
    finally:
        os.unlink(path)


# ---- workers and the dispatch that a receipt made (ch-0012 p2) ---------------------------------------------
def workers():
    """This installation's workers, {id: {state, accepting, local, label}}, from `GET /api/workers`. Raises WfeError."""
    doc = api("workers", timeout=15)
    out = {}
    for w in doc.get("workers") or []:
        if isinstance(w, dict) and w.get("id"):
            out[w["id"]] = {k: w.get(k) for k in ("state", "accepting", "local", "label", "default")}
    if not out:
        raise WfeError("GET /api/workers listed no worker", code="workers-empty", transient=True)
    return out


_support = {"worker": None}


def supports_worker():
    """Whether the installed `agdev core delegate request` takes `--node <worker>` (P1). Checked before a constrained
    delegate node is started; a positive answer is kept for the process. Raises WfeError when the CLI cannot be asked."""
    if _support["worker"]:
        return True
    rc, out, err = cli(["delegate", "help", "request"], timeout=30)
    text = (out or "") + (err or "")
    if rc != 0 and not text.strip():
        raise WfeError("agdev core delegate help request failed", code="cli", transient=True)
    ok = "--node <worker>" in text
    if ok:
        _support["worker"] = True
    return ok


def dispatch_of(ws, wf, run, receipt):
    """The parent's own record of the dispatch a receipt made: [{delegation, uid, seq, at, by, node, worker, runProfile}]
    from its history (`delegation.dispatch` with that receipt). Normally one entry; none when nothing was accepted.
    Raises WfeError when the record cannot be read."""
    rec = run_view(ws, wf, run).get("record") or {}
    if not rec:
        raise WfeError(f"run {ws}/{wf}/{run} cannot be read", code="run-unreadable", transient=True)
    return [{k: h.get(k) for k in ("delegation", "uid", "seq", "at", "by", "node", "worker", "runProfile")}
            for h in rec.get("history") or [] if h.get("op") == "delegation.dispatch" and h.get("receipt") == receipt]


def instruct(ws, wf, run, text, receipt):
    return effect(["run", "instruct", f"{wf}/{run}", "--workspace", ws, "--by", BY, "--from", BY, "--instruction", text, "--receipt", receipt])


def instruct_child(ws, wf, run, delegation, text, receipt):
    """A further instruction to the child through its delegation: read at its next step, nothing running is interrupted."""
    return effect(["delegate", "instruct", f"{wf}/{run}", delegation, "--workspace", ws, "--by", BY, "--instruction", text, "--receipt", receipt])


def cancel_child(ws, wf, run, delegation, reason, receipt):
    return effect(["delegate", "cancel", f"{wf}/{run}", delegation, "--workspace", ws, "--by", BY, "--reason", reason, "--receipt", receipt])


_decisions = {"at": 0.0, "list": []}


def coordination_decisions(now, refresh=True):
    """Recent coordination decisions (warden's), cached: admission is shown, never decided, here. `refresh` False:
    the cached list as it is (the board's overview; the work reader refreshes it in the background)."""
    if refresh and now - _decisions["at"] > 20:
        try:
            rc, out, _ = cli(["coordinate", "decisions", "--json"], timeout=30)
            if rc == 0:
                _decisions["list"] = json.loads(out).get("decisions", [])
        except (WfeError, ValueError):
            pass
        _decisions["at"] = now
    return _decisions["list"]
