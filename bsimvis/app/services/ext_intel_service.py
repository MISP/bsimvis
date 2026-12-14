"""MalwareBazaar and MWDB clients, and the per-file lookup cache.

Every call here sends a hash (or, for `submit`, the whole file) to a third party.
Nothing in the app calls them on its own: only an explicit user action (a Look up
or Submit button, a bulk lookup job, the `bsimvis fetch` CLI). A TLP:RED collection
never talks to any of them, whoever asks. A submit always needs `confirmed`.

Cache: `{coll}:file:{md5}:ext:{source}` = JSON {source, found, fetched_at, tags,
family, first_seen, last_seen, names, url, error}. Imported tags are `mb:<tag>`
/ `mwdb:<tag>` / `vt:<tag>` user tags written by the "ext" writer. A sandbox
source (`vt`, `kunai`) also keeps `analysis_id`, `status` and `pending` while a
submitted file is being analysed; `refresh()` advances it. A file we uploaded
keeps `submitted_at` (ms), so `seen_dates` never takes our own submit as a sighting.

MISP: one source per `[[misp.instances]]` entry, named `misp:<name>`, key in the
env var its `key_env` names. Its tags are already tag ids (`tag_taxonomy.misp_tag_id`:
`misp-galaxy:malpedia:mirai`, `tlp:red`, `misp:<free text>`), `raw_tags` maps each
back to MISP's own string. An instance is untrusted unless `trusted = true`:
trusted only skips the AMBER confirmation. TLP:RED stays blocked for every source.
"""

import fnmatch
import json
import os
import re
import sys
import time

import requests

MB_URL = "https://mb-api.abuse.ch/api/v1/"
VT_URL = "https://www.virustotal.com/api/v3"
VT_DIRECT_MAX = 32 * 1024 * 1024  # larger files go through /files/upload_url
VT_MAX = 650 * 1024 * 1024
UPLOAD_GRACE = 300  # seconds an "uploading" card may wait for its job
SOURCES = ("mb", "mwdb", "vt", "kunai")
SUBMIT = ("vt", "kunai")  # sources that take the file itself
TAG_PREFIX = {s: s for s in SOURCES}
KEY_ENV = {"mb": "MB_API_KEY", "mwdb": "MWDB_API_KEY", "vt": "VT_API_KEY"}


def _call(fn, *a, retries=(5, 15, 45, 90), **kw):
    """One HTTP call, retried with backoff on 429 / 5xx (both APIs rate-limit)."""
    for wait in (*retries, None):
        r = fn(*a, **kw)
        if wait is None or (r.status_code != 429 and r.status_code < 500):
            r.raise_for_status()
            return r
        print(f"HTTP {r.status_code}, retrying in {wait}s", file=sys.stderr)
        time.sleep(wait)


def misp_instances():
    """{source id: instance config} of the configured MISP instances."""
    from bsimvis.app.services.config_service import config_service

    out = {}
    for inst in config_service.get("misp.instances", []) or []:
        if inst.get("name") and inst.get("url"):
            out[f"misp:{inst['name']}"] = inst
    return out


def sources():
    return SOURCES + tuple(misp_instances())


def key_env(source):
    if source.startswith("misp:"):
        return misp_instances().get(source, {}).get("key_env") or "MISP_API_KEY"
    return KEY_ENV.get(source)


def is_trusted(source):
    # ponytail: strict default, only an explicit `trusted = true` (a bool) counts
    return misp_instances().get(source, {}).get("trusted") is True


def mwdb_base():
    return os.environ.get("MWDB_URL", "https://mwdb.cert.pl").rstrip("/")


class Bazaar:
    def __init__(self, retries=(5, 15, 45, 90)):
        self.s = requests.Session()
        self.s.headers["Auth-Key"] = os.environ["MB_API_KEY"]
        self.retries = retries

    def _post(self, **data):
        return _call(self.s.post, MB_URL, data=data, timeout=120, retries=self.retries)

    def tag(self, name, limit=None):
        n = min(limit or 1000, 1000)
        j = self._post(query="get_taginfo", tag=name, limit=n).json()
        if j.get("query_status") == "ok":
            return [d["sha256_hash"] for d in j["data"]]
        # Big tags (Mirai, ...) time out server-side; the family signature does not.
        # The public CSV dumps that used to back this are gone (HTTP 410).
        print(
            f"tag {name}: {j.get('data') or j.get('query_status')}, trying signature",
            file=sys.stderr,
        )
        j = self._post(query="get_siginfo", signature=name, limit=n).json()
        if j.get("query_status") == "ok":
            return [d["sha256_hash"] for d in j["data"]]
        raise RuntimeError(f"tag {name}: {j}")

    def raw(self, h):
        """The full get_info record, or None when MB does not know the hash."""
        j = self._post(query="get_info", hash=h).json()
        if j.get("query_status") in ("hash_not_found", "no_results"):
            return None
        if j.get("query_status") != "ok":
            raise RuntimeError(f"MalwareBazaar: {j.get('query_status')}")
        return j["data"][0]

    def info(self, h):
        d = self.raw(h)
        if d is None:
            raise RuntimeError("unknown hash (hash_not_found)")
        return {
            "names": d.get("file_name"),
            "avtype": d.get("signature"),
            "first_seen": d.get("first_seen"),  # "YYYY-MM-DD HH:MM:SS", UTC
            "last_seen": d.get("last_seen"),
        }, d["sha256_hash"]

    def fetch(self, h):
        """-> (sha256, bytes, metadata row)."""
        import io

        import pyzipper

        meta, sha = self.info(h)  # get_file only takes sha256
        r = self._post(query="get_file", sha256_hash=sha)
        if r.headers.get("content-type", "").startswith("application/json"):
            raise RuntimeError(r.json().get("query_status"))
        with pyzipper.AESZipFile(io.BytesIO(r.content)) as z:
            z.setpassword(b"infected")
            return sha, z.read(z.namelist()[0]), meta


class Mwdb:
    def __init__(self, retries=(5, 15, 45, 90)):
        self.base = mwdb_base()
        self.s = requests.Session()
        self.s.headers["Authorization"] = "Bearer " + os.environ["MWDB_API_KEY"]
        self.retries = retries

    def _get(self, path, **params):
        return _call(
            self.s.get,
            f"{self.base}/api/{path}",
            params=params,
            timeout=300,
            retries=self.retries,
        )

    def tag(self, name, limit=None):
        out, older = [], None
        while True:  # keyset pagination: `older_than` = last id seen
            params = {"query": f'tag:"{name}"'}
            if older:
                params["older_than"] = older
            files = self._get("file", **params).json()["files"]
            if not files or (limit and len(out) >= limit):
                return out
            out += [f["sha256"] for f in files]
            older = files[-1]["id"]

    def raw(self, h):
        """The file record, or None when MWDB does not know the hash."""
        try:
            return self._get(f"file/{h}").json()
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return None
            raise

    def info(self, h):
        d = self.raw(h)
        if d is None:
            raise RuntimeError("unknown hash (404)")
        # Plain tags are families (`mirai`); `yara:`, `runnable:`, `feed:` ... are not.
        fam = [t["tag"] for t in d.get("tags", []) if ":" not in t["tag"]]
        return {
            "names": d.get("file_name"),
            "avtype": fam[0] if fam else None,
            # MWDB has no sighting dates: its upload time is the first sighting.
            "first_seen": d.get("upload_time"),
            "last_seen": None,
        }, d["sha256"]

    def fetch(self, h):
        meta, sha = self.info(h)
        return sha, self._get(f"file/{sha}/download").content, meta


class Vt:
    def __init__(self, retries=(5, 15, 45, 90)):
        self.s = requests.Session()
        self.s.headers["x-apikey"] = os.environ["VT_API_KEY"]
        self.retries = retries

    def _get(self, path):
        return _call(
            self.s.get, f"{VT_URL}/{path}", timeout=120, retries=self.retries
        ).json()["data"]

    def raw(self, h):
        """The file object, or None when VirusTotal does not know the hash."""
        try:
            return self._get(f"files/{h}")
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                return None
            raise

    def upload(self, name, data):
        """-> analysis id."""
        if len(data) > VT_MAX:
            raise RuntimeError("file is over VirusTotal's 650 MB limit")
        url = f"{VT_URL}/files"
        if len(data) > VT_DIRECT_MAX:
            url = self._get("files/upload_url")
        r = _call(
            self.s.post,
            url,
            files={"file": (name, data)},
            timeout=1800,
            retries=self.retries,
        )
        return r.json()["data"]["id"]

    def analysis(self, aid):
        return self._get(f"analyses/{aid}")["attributes"]["status"]


class Misp:
    def __init__(self, inst, retries=(5, 15, 45, 90)):
        self.inst = inst
        self.base = inst["url"].rstrip("/")
        self.s = requests.Session()
        self.s.verify = inst.get("verify_tls", True) is not False
        self.s.headers.update(
            {
                "Authorization": os.environ[inst.get("key_env") or "MISP_API_KEY"],
                "Accept": "application/json",
                "Content-Type": "application/json",
            }
        )
        self.retries = retries

    def raw(self, *hashes, limit=200):
        """Every attribute holding one of these hashes, with its event and tags."""
        body = {
            "returnFormat": "json",
            "value": [h for h in hashes if h],
            "includeEventTags": True,
            "includeContext": True,
            "limit": limit,
        }
        r = _call(
            self.s.post,
            f"{self.base}/attributes/restSearch",
            json=body,
            timeout=120,
            retries=self.retries,
        )
        attrs = (r.json().get("response") or {}).get("Attribute") or []
        if not attrs:
            return None
        return {
            "base": self.base,
            "attributes": attrs,
            "skip_tags": self.inst.get("skip_tags", MISP_SKIP_TAGS),
            "event_view": event_view(self.inst),
            "drop": self.inst.get("drop"),
        }


# Events BsimVis exported itself (worktree-misp-export-pilot tags them
# `bsimvis:*`): a lookup must not confirm our own labels back to us.
MISP_SKIP_TAGS = ("bsimvis:*",)


def kunai_base():
    return os.environ.get("KUNAI_URL", "https://sandbox.kunai.rocks").rstrip("/")


class Kunai:
    """Kunai sandbox. No key: the public instance is open (and shows every submission)."""

    def __init__(self, retries=(5, 15, 45, 90)):
        self.base = kunai_base()
        self.s = requests.Session()
        self.retries = retries

    def _data(self, r):
        j = r.json()
        if j.get("error"):
            raise RuntimeError(str(j["error"])[:200])
        return j["data"]

    def _get(self, path, **params):
        return self._data(
            _call(
                self.s.get,
                f"{self.base}/api/{path}",
                params=params,
                timeout=120,
                retries=self.retries,
            )
        )

    def raw(self, h):
        """The newest analysis of that hash, or None."""
        items = self._get("analyses/search", hash=h, limit=20)["analyses"]
        return max(items, key=lambda a: a["date"]) if items else None

    def analyze(self, name, data):
        """-> analysis uuid."""
        return self._data(
            _call(
                self.s.post,
                f"{self.base}/api/analyze",
                files={"file": (name, data)},
                timeout=1800,
                retries=self.retries,
            )
        )

    def status(self, uuid):
        return self._get(f"analysis/{uuid}/status")


def _tag_value(t):
    return re.sub(r"\s+", "-", str(t).strip().lower())


def _utc(ts):
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts)) if ts else None


def _misp_card(d):
    from bsimvis.app.services.tag_taxonomy import (
        MISP_LOOKUP_DROPS,
        _split_source_tag,
        misp_tag_id,
    )

    skip = [str(g).lower() for g in d.get("skip_tags") or ()]
    drop = d.get("drop") or MISP_LOOKUP_DROPS
    events, raw_tags, family = {}, {}, None
    for a in d.get("attributes") or []:
        ev = a.get("Event") or {}
        names = [
            t["name"]
            for t in (a.get("Tag") or []) + (ev.get("Tag") or [])
            if t.get("name")
        ]
        if any(fnmatch.fnmatch(n.lower(), g) for n in names for g in skip):
            continue
        eid = str(ev.get("id") or a.get("event_id") or "")
        events.setdefault(
            eid,
            {
                "id": eid,
                "uuid": ev.get("uuid"),
                "info": ev.get("info"),
                "date": ev.get("date"),
                "org": (ev.get("Orgc") or {}).get("name"),
                "threat_level_id": ev.get("threat_level_id"),
                "url": f"{d['base']}/events/{d.get('event_view') or 'view'}/{eid}",
            },
        )
        for n in names:
            tid = misp_tag_id(n, drop)
            if tid:
                raw_tags.setdefault(tid, n)
            if not family and tid and tid.startswith("misp-galaxy:malpedia:"):
                family = _split_source_tag(n)[1]
    if not events:
        return {"found": False, "tags": []}
    evs = sorted(events.values(), key=lambda e: e.get("date") or "")
    dates = [e["date"] for e in evs if e.get("date")]
    tlps = [t.split(":", 1)[1] for t in raw_tags if t.startswith("tlp:")]
    return {
        "found": True,
        "family": family,
        "events": evs,
        "first_seen": dates[0] if dates else None,
        "last_seen": dates[-1] if dates else None,
        "url": evs[-1]["url"],
        "tags": sorted(raw_tags),
        "raw_tags": raw_tags,
        "tlp": max(tlps, key=lambda t: TLP_RANK.get(t, 0)) if tlps else None,
    }


# MISP TLP values, strictest last; `white` is the TLP 1.0 name of `clear`.
TLP_RANK = {"clear": 0, "white": 0, "green": 1, "amber": 2, "amber-strict": 3, "red": 4}


def summarize(source, d):
    """A raw API record -> the cached card fields (pure, checked in demo())."""
    if d is None:
        return {"found": False, "tags": []}
    if source.startswith("misp:"):
        return _misp_card(d)
    if source == "mb":
        tags = list(d.get("tags") or [])
        if d.get("signature"):
            tags.insert(0, d["signature"])
        return {
            "found": True,
            "family": d.get("signature"),
            "names": [d["file_name"]] if d.get("file_name") else [],
            "first_seen": d.get("first_seen"),
            "last_seen": d.get("last_seen"),
            "file_type": d.get("file_type"),
            "url": f"https://bazaar.abuse.ch/sample/{d.get('sha256_hash')}/",
            "tags": list(dict.fromkeys(_tag_value(t) for t in tags if t)),
        }
    if source == "vt":
        a = d.get("attributes") or {}
        st = a.get("last_analysis_stats") or {}
        total = sum(st.values())
        fam = (a.get("popular_threat_classification") or {}).get(
            "suggested_threat_label"
        )
        names = [a["meaningful_name"]] if a.get("meaningful_name") else []
        return {
            "found": True,
            "family": fam,
            "names": names,
            "first_seen": _utc(a.get("first_submission_date")),
            # last_analysis_date is a rescan, not a sighting
            "last_seen": _utc(a.get("last_submission_date")),
            "file_type": a.get("type_description"),
            "detections": f"{st.get('malicious', 0)}/{total}" if total else None,
            "url": f"https://www.virustotal.com/gui/file/{d.get('id')}",
            "tags": list(
                dict.fromkeys(_tag_value(t) for t in [fam, *(a.get("tags") or [])] if t)
            ),
        }
    if source == "kunai":
        return {
            "found": True,
            "status": d.get("status"),
            "pending": d.get("status") in ("unqueued", "queued", "running"),
            "analysis_id": d.get("uuid"),
            "first_seen": None,
            "last_seen": None,
            "url": f"{kunai_base()}/analysis/{d.get('uuid')}",
            "tags": [],
        }
    tags = [t["tag"] for t in d.get("tags") or [] if t.get("tag")]
    fam = [t for t in tags if ":" not in t]
    return {
        "found": True,
        "family": fam[0] if fam else None,
        "names": [d["file_name"]] if d.get("file_name") else [],
        "first_seen": d.get("upload_time"),
        "last_seen": None,
        "file_type": d.get("file_type"),
        "url": f"{mwdb_base()}/file/{d.get('sha256')}",
        "tags": list(dict.fromkeys(_tag_value(t) for t in tags)),
    }


def cache_key(collection, md5, source):
    return f"{collection}:file:{md5}:ext:{source}"


def configured():
    return {
        **{s: bool(os.environ.get(key_env(s))) for s in sources() if key_env(s)},
        "kunai": True,
    }


def misp_info():
    """What the UI shows per MISP instance. Never the key."""
    return {
        s: {
            "name": i["name"],
            "url": i["url"].rstrip("/"),
            "trusted": is_trusted(s),
            "key_env": key_env(s),
        }
        for s, i in misp_instances().items()
    }


def _client(source, retries):
    if source.startswith("misp:"):
        return Misp(misp_instances()[source], retries)
    return {"mb": Bazaar, "mwdb": Mwdb, "vt": Vt, "kunai": Kunai}[source](retries)


def gate(r, collection, source, confirmed=False, upload=False):
    """Raises unless this collection may talk to `source`. TLP:RED never does.
    A trusted MISP instance needs no confirmation on AMBER."""
    if source not in sources():
        raise ValueError(f"unknown source {source!r}")
    env = key_env(source)
    if env and not os.environ.get(env):
        raise RuntimeError(f"{env} is not set on the server")
    from bsimvis.app.services import access_service

    tlp = access_service.get_access(collection, r)["tlp"]
    if tlp in access_service.BLOCK_TLPS:
        raise PermissionError(
            f"{collection} is TLP:{tlp.upper()}: nothing leaves the instance"
        )
    if is_trusted(source) and not upload:
        return
    if (upload or tlp not in access_service.EXT_TLPS) and not confirmed:
        raise PermissionError(
            f"{collection} is TLP:{tlp.upper()}: confirm in the UI to send"
            if not upload
            else "uploading a file needs confirmation (confirm_tlp)"
        )


def _store(r, collection, md5, source, doc):
    r.set(cache_key(collection, md5, source), json.dumps(doc))
    return doc


def _card(r, collection, md5, source, fetch):
    """Cache and return the card `fetch()` (the raw record) gives; an error is a card too."""
    doc = {"source": source, "fetched_at": int(time.time() * 1000)}
    raw = r.get(cache_key(collection, md5, source))
    if raw and json.loads(raw).get("submitted_at"):
        doc["submitted_at"] = json.loads(raw)["submitted_at"]
    try:
        doc.update(summarize(source, fetch()))
    except Exception as e:
        doc.update({"found": False, "tags": [], "error": str(e)[:300]})
    return _store(r, collection, md5, source, doc)


def lookup(r, collection, md5, source, sha256=None, retries=(5, 15), confirmed=False):
    """Ask `source` about one file, cache and return the card. Sends the hash out.

    AMBER collections need `confirmed` (the user accepted the UI warning); RED never."""
    gate(r, collection, source, confirmed)

    def fetch():
        client = _client(source, retries)
        if source.startswith("misp:"):
            return client.raw(md5, sha256)
        return client.raw(sha256 or md5)

    return _card(r, collection, md5, source, fetch)


MISP_CHUNK = 25  # files per restSearch


def _misp_part(raw, hashes):
    """The part of a batched MISP answer about one file (its md5 / sha256), else None."""
    hs = {h.lower() for h in hashes if h}
    mine = [
        a
        for a in (raw or {}).get("attributes") or []
        if hs & set(str(a.get("value", "")).lower().split("|"))
    ]
    return {**raw, "attributes": mine} if mine else None


def lookup_many(r, collection, files, source, retries=(5, 15, 45), confirmed=False):
    """Look up [(md5, sha256)] on one source and yield (md5, card). Sends the hashes out.

    One client (one HTTP session) for the whole list; MISP asks MISP_CHUNK
    files per restSearch instead of one call per file."""
    gate(r, collection, source, confirmed)
    client = _client(source, retries)
    if not source.startswith("misp:"):
        for md5, sha in files:
            yield md5, _card(r, collection, md5, source, lambda: client.raw(sha or md5))
        return
    for i in range(0, len(files), MISP_CHUNK):
        part = files[i : i + MISP_CHUNK]
        try:
            raw, err = (
                client.raw(*(h for f in part for h in f), limit=200 * len(part)),
                None,
            )
        except Exception as e:
            raw, err = None, e

        def fetch(md5, sha):
            if err:
                raise err
            return _misp_part(raw, (md5, sha)) if raw else None

        for md5, sha in part:
            yield md5, _card(r, collection, md5, source, lambda: fetch(md5, sha))


def submit(r, collection, md5, source, data, sha256=None, confirmed=False):
    """Upload the file itself to a sandbox source and cache a pending card.

    Kunai: reuses an existing analysis of the same hash. VT: lookups happen after
    the analysis completes (`refresh`). The file is sent under its md5, not its name."""
    if source not in SUBMIT:
        raise ValueError(f"{source!r} takes no uploads")
    gate(r, collection, source, confirmed, upload=True)
    doc = {"source": source, "fetched_at": int(time.time() * 1000), "tags": []}
    try:
        client = _client(source, (5, 15))
        old = client.raw(sha256 or md5) if source == "kunai" else None
        if old:
            doc.update(summarize(source, old))
        else:
            aid = (
                client.analyze(md5, data)
                if source == "kunai"
                else client.upload(md5, data)
            )
            doc.update(
                found=source == "kunai",
                pending=True,
                status="queued",
                analysis_id=aid,
                submitted_at=doc["fetched_at"],
            )
            if source == "kunai":
                doc["url"] = f"{kunai_base()}/analysis/{aid}"
    except Exception as e:
        doc.update({"found": False, "error": str(e)[:300]})
    return _store(r, collection, md5, source, doc)


def refresh(r, collection, md5, source, sha256=None):
    """Advance a pending sandbox card. Sends the analysis id (VT: the hash once it is done)."""
    gate(r, collection, source, confirmed=True)
    card = cached(r, collection, md5).get(source)
    if card and card.get("status") == "uploading":
        # the EXT_SUBMIT job died or no worker knows it: do not stay "uploading" forever
        if time.time() * 1000 - card.get("fetched_at", 0) > UPLOAD_GRACE * 1000:
            card.update(
                pending=False,
                error="Upload did not finish (job failed or no worker ran it)",
            )
            return _store(r, collection, md5, source, card)
        return card
    if not card or not card.get("pending") or not card.get("analysis_id"):
        return card
    try:
        client = _client(source, (5, 15))
        st = (
            client.status(card["analysis_id"])
            if source == "kunai"
            else client.analysis(card["analysis_id"])
        )
        if source == "kunai":
            card.update(status=st, pending=st in ("unqueued", "queued", "running"))
            if st == "failed":
                card["error"] = "Kunai analysis failed"
        elif st == "completed":
            card = {
                **card,
                **summarize("vt", client.raw(sha256 or md5)),
                "pending": False,
                "status": st,
            }
        else:
            card["status"] = st
    except Exception as e:
        card["error"] = str(e)[:300]
    card["fetched_at"] = int(time.time() * 1000)
    return _store(r, collection, md5, source, card)


def cached(r, collection, md5):
    """{source: card} of what earlier lookups stored. No network."""
    srcs = sources()
    pipe = r.pipeline(transaction=False)
    for s in srcs:
        pipe.get(cache_key(collection, md5, s))
    cards = {s: json.loads(v) for s, v in zip(srcs, pipe.execute()) if v}
    for s, card in cards.items():
        if s.startswith("misp:") and card.get("events"):
            _relink(card, misp_instances()[s])
    return cards


def seen_dates(meta, cards, tlp="clear"):
    """Oldest first_seen / latest last_seen over the file meta and its cached cards.

    -> {"first_seen": (ms, source) | None, "last_seen": ...}; meta wins ties.
    Skipped: a VT date at or after our own upload (`submitted_at`), and a MISP
    card stricter than the collection's `tlp`. Pure."""
    from bsimvis.app.services.index_service import normalize_timestamp

    rank = lambda t: TLP_RANK.get(str(t or "clear").replace("+", "-"), 0)
    out = {}
    for field, pick in (("first_seen", min), ("last_seen", max)):
        t = normalize_timestamp(meta.get(field), pick)
        best = (t, "meta") if t else None
        for src, card in cards.items():
            if src.startswith("misp:") and rank(card.get("tlp")) > rank(tlp):
                continue
            t = normalize_timestamp(card.get(field), pick)
            if not t or t >= (card.get("submitted_at") or float("inf")):
                continue
            if not best or pick(t, best[0]) != best[0]:
                best = (t, src)
        out[field] = best
    return out


def event_view(inst):
    """The event page of a MISP `version`: `view2` from 2.5.35 (Overmind, the only
    UI in 3.0, where `view` fails: misppriv.circl.lu), `view` before or unknown."""
    v = tuple(int(x) for x in re.findall(r"\d+", str(inst.get("version") or ""))[:3])
    return "view2" if v >= (2, 5, 35) else "view"


def _relink(card, inst):
    """Event links from the current config, so a `version` change fixes old cards."""
    view = event_view(inst)
    base = inst["url"].rstrip("/")
    for e in card["events"]:
        e["url"] = f"{base}/events/{view}/{e['id']}"
    card["url"] = card["events"][-1]["url"]


def tag_id(source, t):
    """A card tag -> the tag written on the file. MISP cards already hold ids."""
    return t if source.startswith("misp:") else f"{TAG_PREFIX[source]}:{t}"


def import_tags(collection, md5, source, card, tag_service):
    """Write a card's tags as `mb:<tag>` / `mwdb:<tag>` (MISP: as routed) on the
    file. -> tags added."""
    from bsimvis.app.services.redis_client import get_redis

    # add_user_tag answers True for a tag already there: skip those, so `added`
    # is what this import really added.
    meta = get_redis().get(f"{collection}:file:{md5}:meta")
    have = set(json.loads(meta).get("user_tags") or []) if meta else set()
    added = []
    for t in card.get("tags") or []:
        tag = tag_id(source, t)
        if tag in have:
            continue
        if tag_service.add_user_tag(
            collection, "file", f"{collection}:file:{md5}", tag, writer="ext"
        ):
            added.append(tag)
    return added


def _check_lookup_many():
    """lookup_many with a fake store and client: one restSearch per MISP_CHUNK files."""
    global _client, gate

    class R(dict):
        def get(self, k):
            return dict.get(self, k)

        def set(self, k, v):
            self[k] = v

    calls = []

    class FakeMisp:
        def raw(self, *hs, limit=200):
            calls.append(len(hs))
            if len(calls) == 2:
                raise RuntimeError("boom")
            return {
                "base": "b",
                "attributes": [
                    {
                        "value": f"f|{hs[0]}",
                        "event_id": "1",
                        "Event": {"id": "1", "date": "2026-01-01"},
                    }
                ],
            }

    real = _client, gate
    _client, gate = (lambda s, r: FakeMisp()), (lambda *a, **k: None)
    try:
        r = R()
        files = [(f"m{i}", f"s{i}") for i in range(MISP_CHUNK + 3)]
        cards = dict(lookup_many(r, "c", files, "misp:x"))
    finally:
        _client, gate = real
    assert calls == [2 * MISP_CHUNK, 6], calls
    assert cards["m0"]["found"] and not cards["m1"]["found"], cards["m1"]
    assert "boom" in cards[f"m{MISP_CHUNK}"]["error"]
    assert json.loads(r[cache_key("c", "m0", "misp:x")])["first_seen"] == "2026-01-01"


def demo():
    mb = summarize(
        "mb",
        {
            "sha256_hash": "ab" * 32,
            "signature": "Mirai",
            "tags": ["mirai", "elf", "Botnet arm"],
            "file_name": "x.elf",
            "first_seen": "2026-10-02 10:00:00",
        },
    )
    assert mb["tags"] == ["mirai", "elf", "botnet-arm"], mb
    assert mb["url"].endswith("/sample/" + "ab" * 32 + "/") and mb["family"] == "Mirai"
    mw = summarize(
        "mwdb",
        {"sha256": "cd" * 32, "tags": [{"tag": "yara:win_x"}, {"tag": "mirai"}]},
    )
    assert mw["family"] == "mirai" and mw["tags"] == ["yara:win_x", "mirai"], mw
    assert summarize("mb", None) == {"found": False, "tags": []}
    vt = summarize(
        "vt",
        {
            "id": "ef" * 32,
            "attributes": {
                "last_analysis_stats": {"malicious": 5, "undetected": 60},
                "popular_threat_classification": {
                    "suggested_threat_label": "trojan.mirai"
                },
                "tags": ["elf", "Upx"],
                "first_submission_date": 86400,
            },
        },
    )
    assert vt["detections"] == "5/65" and vt["tags"] == [
        "trojan.mirai",
        "elf",
        "upx",
    ], vt
    assert vt["first_seen"] == "1970-01-02 00:00:00"
    kn = summarize("kunai", {"uuid": "u1", "status": "running"})
    assert kn["pending"] and kn["url"].endswith("/analysis/u1"), kn
    ev = {"id": "7", "uuid": "e7", "info": "Mirai wave", "date": "2026-10-01"}
    mi = summarize(
        "misp:circl",
        {
            "base": "https://misp.example",
            "skip_tags": MISP_SKIP_TAGS,
            "attributes": [
                {
                    "event_id": "7",
                    "Event": {**ev, "Tag": [{"name": "tlp:amber+strict"}]},
                    "Tag": [
                        {"name": 'misp-galaxy:malpedia="Mirai"'},
                        {"name": "Honeypot"},
                        {"name": 'workflow:state="incomplete"'},
                        {"name": 'misp-galaxy:mitre-attack-pattern="Obf - T1027"'},
                    ],
                },
                {  # our own export: ignored
                    "event_id": "9",
                    "Event": {"id": "9", "date": "2020-01-01"},
                    "Tag": [{"name": 'bsimvis:scope="core"'}, {"name": "tlp:red"}],
                },
            ],
        },
    )
    assert mi["tags"] == [
        "misp-galaxy:malpedia:mirai",
        "misp:honeypot",
        "mitre:t1027",
        "tlp:amber-strict",
    ], mi["tags"]
    assert mi["family"] == "Mirai" and mi["tlp"] == "amber-strict", mi
    assert (
        mi["raw_tags"]["misp-galaxy:malpedia:mirai"] == 'misp-galaxy:malpedia="Mirai"'
    )
    assert mi["first_seen"] == "2026-10-01" and len(mi["events"]) == 1, mi
    assert mi["url"] == "https://misp.example/events/view/7"
    v2 = summarize(
        "misp:x",
        {
            "base": "https://m",
            "event_view": "view2",
            "attributes": [{"event_id": "3", "Event": {"id": "3"}}],
        },
    )
    assert v2["url"] == "https://m/events/view2/3", v2
    assert [event_view({"version": v}) for v in ("3.0", "2.5.35", "2.5.4", "")] == [
        "view2",
        "view2",
        "view",
        "view",
    ]
    _relink(mi, {"url": "https://misp.example/", "version": "3.0"})
    assert mi["url"] == "https://misp.example/events/view2/7", mi["url"]
    assert tag_id("misp:circl", "tlp:red") == "tlp:red" and tag_id("mb", "x") == "mb:x"
    batch = {"base": "b", "attributes": [{"value": "x.elf|AA"}, {"value": "bb"}]}
    assert _misp_part(batch, ("aa", None))["attributes"] == [{"value": "x.elf|AA"}]
    assert _misp_part(batch, ("cc", "dd")) is None
    _check_lookup_many()
    day = 86400000
    sd = seen_dates(
        {"first_seen": "1970-01-11"},
        {
            "mb": {"first_seen": "1970-01-06 00:00:00", "last_seen": "1970-01-20"},
            "vt": {
                "first_seen": "1970-01-03 00:00:00",
                "last_seen": "1970-01-31 00:00:00",
                "submitted_at": 3 * day,
            },
            "misp:x": {"first_seen": "1970-01-01", "tlp": "amber+strict"},
            "mwdb": {"first_seen": None},
        },
        tlp="green",
    )
    # vt first (2) beats mb (5); vt last (30) is our own upload, mb (19) wins
    assert sd == {"first_seen": (2 * day, "vt"), "last_seen": (19 * day, "mb")}, sd
    t = 1_700_000_000_000  # meta holds ms
    assert seen_dates({"first_seen": t}, {"mb": {"first_seen": t}})["first_seen"] == (
        t,
        "meta",
    )
    assert (
        seen_dates({}, {"misp:x": {"first_seen": "1970-01-02", "tlp": "red"}}, "amber")[
            "first_seen"
        ]
        is None
    )
    print("ext_intel_service: ok")


if __name__ == "__main__":
    demo()
