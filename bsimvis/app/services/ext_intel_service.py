"""MalwareBazaar and MWDB clients, and the per-file lookup cache.

Every call here sends a hash (or, for `submit`, the whole file) to a third party.
Nothing in the app calls them on its own: only an explicit user action (a Look up
or Submit button, a bulk lookup job, the `bsimvis fetch` CLI). A TLP:RED collection
never talks to any of them, whoever asks. A submit always needs `confirmed`.

Cache: `{coll}:file:{md5}:ext:{source}` = JSON {source, found, fetched_at, tags,
family, first_seen, last_seen, names, url, error}. Imported tags are `mb:<tag>`
/ `mwdb:<tag>` / `vt:<tag>` user tags written by the "ext" writer. A sandbox
source (`vt`, `kunai`) also keeps `analysis_id`, `status` and `pending` while a
submitted file is being analysed; `refresh()` advances it.
"""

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


def summarize(source, d):
    """A raw API record -> the cached card fields (pure, checked in demo())."""
    if d is None:
        return {"found": False, "tags": []}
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
            "last_seen": _utc(a.get("last_analysis_date")),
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
        **{s: bool(os.environ.get(k)) for s, k in KEY_ENV.items()},
        "kunai": True,
    }


def _client(source, retries):
    return {"mb": Bazaar, "mwdb": Mwdb, "vt": Vt, "kunai": Kunai}[source](retries)


def gate(r, collection, source, confirmed=False, upload=False):
    """Raises unless this collection may talk to `source`. TLP:RED never does."""
    if source not in SOURCES:
        raise ValueError(f"unknown source {source!r}")
    if source in KEY_ENV and not os.environ.get(KEY_ENV[source]):
        raise RuntimeError(f"{KEY_ENV[source]} is not set on the server")
    from bsimvis.app.services import access_service

    tlp = access_service.get_access(collection, r)["tlp"]
    if tlp in access_service.BLOCK_TLPS:
        raise PermissionError(
            f"{collection} is TLP:{tlp.upper()}: nothing leaves the instance"
        )
    if (upload or tlp not in access_service.EXT_TLPS) and not confirmed:
        raise PermissionError(
            f"{collection} is TLP:{tlp.upper()}: confirm in the UI to send"
            if not upload
            else "uploading a file needs confirmation (confirm_tlp)"
        )


def _store(r, collection, md5, source, doc):
    r.set(cache_key(collection, md5, source), json.dumps(doc))
    return doc


def lookup(r, collection, md5, source, sha256=None, retries=(5, 15), confirmed=False):
    """Ask `source` about one file, cache and return the card. Sends the hash out.

    AMBER collections need `confirmed` (the user accepted the UI warning); RED never."""
    gate(r, collection, source, confirmed)
    doc = {"source": source, "fetched_at": int(time.time() * 1000)}
    try:
        doc.update(summarize(source, _client(source, retries).raw(sha256 or md5)))
    except Exception as e:
        doc.update({"found": False, "tags": [], "error": str(e)[:300]})
    return _store(r, collection, md5, source, doc)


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
                found=source == "kunai", pending=True, status="queued", analysis_id=aid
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
    pipe = r.pipeline(transaction=False)
    for s in SOURCES:
        pipe.get(cache_key(collection, md5, s))
    return {s: json.loads(v) for s, v in zip(SOURCES, pipe.execute()) if v}


def import_tags(collection, md5, source, card, tag_service):
    """Write a card's tags as `mb:<tag>` / `mwdb:<tag>` on the file. -> tags added."""
    added = []
    for t in card.get("tags") or []:
        tag = f"{TAG_PREFIX[source]}:{t}"
        if tag_service.add_user_tag(
            collection, "file", f"{collection}:file:{md5}", tag, writer="ext"
        ):
            added.append(tag)
    return added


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
    print("ext_intel_service: ok")


if __name__ == "__main__":
    demo()
