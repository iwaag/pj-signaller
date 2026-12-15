"""Notices a project posts for a person (expo p1 ex2): who needs to be told something that pages show.

signaller keeps them, generic: a notice has an id its poster chooses, a title, an
optional absolute link, the posting project and who acted. A notice is for the person: an installation has one
(the core's), so `to` is optional, kept only as given for the record (`given_to`) and never filters. Posting the same body again changes nothing; a different
title or link updates it; a withdrawn notice posted again is active again. Stdlib only.

ensure_notification p3: every change that makes or keeps a notice active (posted, updated, active again) raises its
`revision`. A withdrawal may name the revision its caller observed (`if_revision`): it is checked in the same
transaction, so a retried withdrawal of an older opening never takes down a newer post under the same ID. An unknown ID
is answered 404 with code `notice-absent` (confirmed absence), distinct from a malformed ID (400 `notice-id`)."""
import re

import wfe
from store import PlanError, now_iso

NID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9:._-]{0,127}$")
URL = re.compile(r"^https?://[^\s]+$")

SCHEMA = """
CREATE TABLE IF NOT EXISTS notices(
  id TEXT PRIMARY KEY, to_person TEXT NOT NULL, title TEXT NOT NULL, link TEXT, from_project TEXT,
  posted TEXT NOT NULL, updated TEXT NOT NULL, by TEXT NOT NULL,
  withdrawn TEXT, withdrawn_by TEXT, withdraw_reason TEXT);
"""


class Notices:
    def __init__(self, store):
        self.S, self.db = store, store.db
        self.db.executescript(SCHEMA)
        if "revision" not in {c["name"] for c in self.db.execute("PRAGMA table_info(notices)").fetchall()}:
            self.db.execute("ALTER TABLE notices ADD COLUMN revision INTEGER NOT NULL DEFAULT 1")

    @staticmethod
    def shape(r, all_=False):
        o = {"id": r["id"], "to": wfe.the_person() or r["to_person"] or None, "given_to": r["to_person"] or None, "title": r["title"], "link": r["link"], "from": r["from_project"],
             "posted": r["posted"], "updated": r["updated"], "by": r["by"], "revision": r["revision"]}
        if all_:
            o.update(withdrawn=r["withdrawn"], withdrawn_by=r["withdrawn_by"], withdraw_reason=r["withdraw_reason"])
        return o

    def get(self, nid):
        return self.S.one("SELECT * FROM notices WHERE id=?", (nid,))

    def post(self, b, by):
        nid = str(b.get("id") or "").strip()
        to = str(b.get("to") or "").strip()
        title = str(b.get("title") or "").strip()
        link = str(b.get("link") or "").strip() or None
        frm = str(b.get("from") or "").strip() or None
        if not NID.match(nid):
            raise PlanError(400, "id is required: the poster's own name for the notice, e.g. curator:expo:20261205-games ([A-Za-z0-9:._-], up to 128)")
        if not title:
            raise PlanError(400, "title is required")
        if link and not URL.match(link):
            raise PlanError(400, "link, when given, is an absolute http(s) URL")
        at = now_iso()
        with self.S.tx():
            r = self.get(nid)
            if not r:
                self.db.execute("INSERT INTO notices(id,to_person,title,link,from_project,posted,updated,by) VALUES(?,?,?,?,?,?,?,?)", (nid, to, title, link, frm, at, at, by))
                changed, why = True, "posted"
            elif r["withdrawn"] is None and (r["to_person"], r["title"], r["link"], r["from_project"]) == (to, title, link, frm):
                changed, why = False, "unchanged"
            else:
                again = r["withdrawn"] is not None
                self.db.execute("UPDATE notices SET to_person=?,title=?,link=?,from_project=?,updated=?,by=?,withdrawn=NULL,withdrawn_by=NULL,withdraw_reason=NULL,revision=revision+1 WHERE id=?",
                                (to, title, link, frm, at, by, nid))
                changed, why = True, "active again" if again else "updated"
        return {**self.shape(self.get(nid), True), "changed": changed, "effect": why}

    def withdraw(self, nid, by, reason=None, if_revision=None):
        if not NID.match(nid or ""):
            raise PlanError(400, f"{nid!r} is not a notice id ([A-Za-z0-9:._-], up to 128)", code="notice-id")
        at = now_iso()
        with self.S.tx():
            r = self.get(nid)
            if not r:
                raise PlanError(404, f"no notice {nid}", code="notice-absent")
            if if_revision is not None and str(if_revision) != str(r["revision"]):
                raise PlanError(409, f"notice {nid} is at revision {r['revision']}, not {if_revision}: it was posted again; re-read what it stands for", code="notice-changed", current=self.shape(r, True))
            if r["withdrawn"] is not None:
                changed = False
            else:
                self.db.execute("UPDATE notices SET withdrawn=?, withdrawn_by=?, withdraw_reason=?, updated=? WHERE id=?",
                                (at, by, (str(reason).strip() or None) if reason else None, at, nid))
                changed = True
        return {**self.shape(self.get(nid), True), "changed": changed, "effect": "withdrawn" if changed else "already withdrawn"}

    def list(self, to=None, all_=False):
        """Every active notice: they are for the person, and `to` (kept only as given) is not used to filter."""
        sql, a = "SELECT * FROM notices WHERE 1=1", []
        if not all_:
            sql += " AND withdrawn IS NULL"
        return {"notices": [self.shape(r, all_) for r in self.S.rows(sql + " ORDER BY updated DESC, posted DESC, id", a)]}
