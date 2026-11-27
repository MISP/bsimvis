import uuid
import time
import logging
import json
from .redis_client import get_redis
from bsimvis.app.services import access_service
from redis.exceptions import WatchError
from bsimvis.app.services.index_service import (
    resolve_origin_collection,
    _index_tag,
    _unindex_tag,
)


def _normalize_collection(collection, entity_id=None):
    return resolve_origin_collection(collection, entity_id)


class NoteService:
    def __init__(self, r=None):
        self.r = r or get_redis()

    def _resolve_func_id(self, collection, entity_id):
        """Resolves a function ID into its meta document key."""
        collection = _normalize_collection(collection, entity_id)
        resolved_id = entity_id.replace(":function:", ":func:")
        if ":col:" in resolved_id:
            resolved_id = resolved_id.split(":col:")[-1]
        elif resolved_id.startswith("idx:"):
            parts = resolved_id.split(":")
            if len(parts) >= 5:
                resolved_id = f"{parts[1]}:func:{parts[3]}:{parts[4]}"

        if resolved_id.endswith(":meta"):
            return resolved_id
        return f"{resolved_id}:meta"

    def _get_doc(self, doc_id):
        raw = self.r.get(doc_id)
        if not raw:
            return None
        try:
            return json.loads(raw)
        except Exception as e:
            logging.error(f"NoteService: Error decoding JSON for key {doc_id}: {e}")
            return None

    def _set_doc(self, doc_id, doc):
        self.r.set(doc_id, json.dumps(doc))

    def add_note(self, collection, func_id, text, owner="user"):
        """Adds a note to a function and updates indices."""
        collection = _normalize_collection(collection, func_id)
        r = self.r
        text = text.strip()
        if not text:
            return None

        doc_id = self._resolve_func_id(collection, func_id)
        note = {
            "id": str(uuid.uuid4()),
            "text": text,
            "owner": owner,
            "author": access_service.current_user(),
            "timestamp": int(time.time() * 1000),
        }

        try:
            # 1. Fetch current document
            doc = self._get_doc(doc_id)
            if not doc:
                logging.error(f"NoteService: Document {doc_id} not found.")
                return None

            json_field = "notes"
            count_field = "note_count"
            owner_field = "note_owners"

            # 2. Update Notes
            notes = doc.get(json_field, [])
            if not isinstance(notes, list):
                notes = []
            notes.append(note)
            doc[json_field] = notes
            doc[count_field] = len(notes)

            # 3. Update note_owners for indexing
            owners = doc.get(owner_field, [])
            if not isinstance(owners, list):
                owners = []

            if owner not in owners:
                owners.append(owner)
                doc[owner_field] = owners

            self._set_doc(doc_id, doc)

            # Indexing
            if owner not in doc.get(owner_field, []) or True:  # enforce check/index
                indexed_id = doc_id[:-5] if doc_id.endswith(":meta") else doc_id
                index_key = f"{collection}:idx:func:note_owners:{owner.lower()}"
                r.sadd(index_key, indexed_id)

                registry_key = f"{collection}:reg:func:note_owners"
                r.sadd(registry_key, index_key)

                # Propagate to all associated pools
                associated_pools = r.smembers(f"{collection}:pools")
                for p_id in associated_pools:
                    p_id = p_id.decode() if isinstance(p_id, bytes) else p_id
                    pool_coll = f"global:pool:{p_id}"
                    pool_index_key = f"{pool_coll}:idx:func:note_owners:{owner.lower()}"
                    r.sadd(pool_index_key, indexed_id)
                    pool_registry_key = f"{pool_coll}:reg:func:note_owners"
                    r.sadd(pool_registry_key, pool_index_key)

            return note
        except Exception as e:
            logging.error(f"NoteService: Error adding note to {func_id}: {e}")
            return None

    def update_note(self, collection, func_id, note_id, text):
        """Updates an existing note's text."""
        collection = _normalize_collection(collection, func_id)
        doc_id = self._resolve_func_id(collection, func_id)

        try:
            json_field = "notes"
            doc = self._get_doc(doc_id)
            if not doc:
                return None

            notes = doc.get(json_field, [])
            for note in notes:
                if note["id"] == note_id:
                    note["text"] = text
                    note["timestamp"] = int(time.time() * 1000)
                    doc[json_field] = notes
                    self._set_doc(doc_id, doc)
                    return note
            return None
        except Exception as e:
            logging.error(f"NoteService: Error updating note {note_id}: {e}")
            return None

    def remove_note(self, collection, func_id, note_id):
        """Removes a note and updates indices if necessary."""
        collection = _normalize_collection(collection, func_id)
        r = self.r
        doc_id = self._resolve_func_id(collection, func_id)

        try:
            json_field = "notes"
            count_field = "note_count"
            owner_field = "note_owners"

            doc = self._get_doc(doc_id)
            if not doc:
                return False

            notes = doc.get(json_field, [])
            new_notes = [n for n in notes if n["id"] != note_id]

            if len(new_notes) == len(notes):
                return False

            doc[json_field] = new_notes
            doc[count_field] = len(new_notes)

            # Update owners index if this was the last note by this owner
            remaining_owners = set(n["owner"] for n in new_notes)
            old_owners = set(n["owner"] for n in notes)
            removed_owners = old_owners - remaining_owners

            doc[owner_field] = list(remaining_owners)
            self._set_doc(doc_id, doc)

            indexed_id = doc_id[:-5] if doc_id.endswith(":meta") else doc_id
            for owner in removed_owners:
                index_key = f"{collection}:idx:func:note_owners:{owner.lower()}"
                r.srem(index_key, indexed_id)
                associated_pools = r.smembers(f"{collection}:pools")
                for p_id in associated_pools:
                    p_id = p_id.decode() if isinstance(p_id, bytes) else p_id
                    pool_coll = f"global:pool:{p_id}"
                    pool_index_key = f"{pool_coll}:idx:func:note_owners:{owner.lower()}"
                    r.srem(pool_index_key, indexed_id)

            return True
        except Exception as e:
            logging.error(f"NoteService: Error removing note {note_id}: {e}")
            return False

    def get_notes(self, collection, func_id):
        """Returns all notes for a function."""
        collection = _normalize_collection(collection, func_id)
        doc_id = self._resolve_func_id(collection, func_id)
        json_field = "notes"
        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return []
            return doc.get(json_field, [])
        except:
            return []

    def set_user_name(self, func_id, name, source="user"):
        """Sets (or, with an empty name, clears) a function's analyst-chosen name.

        Stored on the origin function doc, so every collection, pool and N-way
        view over that function sees it. The doc write and the `user_name` index
        move in one WATCH/MULTI, so a concurrent note or rename is retried
        instead of lost. Each change is appended to `user_name_history`.

        With sign-in on, the shared `user_name` belongs to whoever set it: a
        collection writer, its setter, or anyone while it is empty may change
        it. Anyone else's rename lands in `user_names[user]`, their own name for
        the function, and the shared one stays. Returns False, True (shared) or
        "personal".
        """
        doc_id = self._resolve_func_id(None, func_id)
        base_id = doc_id[:-5]
        coll = base_id.split(":func:")[0]
        name = (name or "").strip()
        user = access_service.current_user()
        writer = access_service.is_admin(user) or access_service.can(
            user, coll, "write"
        )
        pools = [
            f"global:pool:{p.decode() if isinstance(p, bytes) else p}"
            for p in self.r.smembers(f"{coll}:pools")
        ]
        for _ in range(5):
            with self.r.pipeline() as pipe:
                try:
                    pipe.watch(doc_id)
                    raw = pipe.get(doc_id)
                    if not raw:
                        return False
                    doc = json.loads(raw)
                    old = doc.get("user_name")
                    shared = (
                        writer or not old or doc.get("user_name_by") in (None, user)
                    )
                    if not shared:
                        mine = doc.setdefault("user_names", {})
                        if name:
                            mine[user] = name
                        else:
                            mine.pop(user, None)
                        pipe.multi()
                        pipe.set(doc_id, json.dumps(doc))
                        pipe.execute()
                        return "personal"
                    if name == (old or ""):
                        return True
                    if name:
                        doc["user_name"] = name
                        doc["user_name_source"] = source
                        if user:
                            doc["user_name_by"] = user
                    else:
                        doc.pop("user_name", None)
                        doc.pop("user_name_source", None)
                        doc.pop("user_name_by", None)
                    if user and (doc.get("user_names") or {}).get(user) == name:
                        doc["user_names"].pop(user)
                    doc.setdefault("user_name_history", []).append(
                        {
                            "name": name,
                            "source": source,
                            "user": user,
                            "timestamp": int(time.time() * 1000),
                        }
                    )
                    pipe.multi()
                    pipe.set(doc_id, json.dumps(doc))
                    for c in [coll] + pools:
                        if old:
                            _unindex_tag(pipe, c, "func", "user_name", old, base_id)
                        if name:
                            _index_tag(pipe, c, "func", "user_name", name, base_id)
                    pipe.execute()
                    return True
                except WatchError:
                    continue
        return False

    def set_user_names(self, renames):
        """Applies `[(func_id, name, source)]`; returns `(took, personal)` func ids."""
        took, personal = [], []
        for f, n, s in renames:
            res = self.set_user_name(f, n, s)
            if res == "personal":
                personal.append(f)
            elif res:
                took.append(f)
        return took, personal

    # --- File notes ---

    def _resolve_file_id(self, collection, file_id):
        """Resolves a file ID into its meta document key."""
        collection = _normalize_collection(collection, file_id)
        resolved_id = file_id
        if ":col:" in resolved_id:
            resolved_id = resolved_id.split(":col:")[-1]
        if resolved_id.endswith(":meta"):
            return resolved_id
        return f"{resolved_id}:meta"

    def add_file_note(self, collection, file_id, text, owner="user"):
        """Adds a note to a file and updates indices."""
        collection = _normalize_collection(collection, file_id)
        r = self.r
        text = text.strip()
        if not text:
            return None

        doc_id = self._resolve_file_id(collection, file_id)
        note = {
            "id": str(uuid.uuid4()),
            "text": text,
            "owner": owner,
            "author": access_service.current_user(),
            "timestamp": int(time.time() * 1000),
        }

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                logging.error(f"NoteService: File document {doc_id} not found.")
                return None

            json_field = "notes"
            count_field = "note_count"
            owner_field = "note_owners"

            notes = doc.get(json_field, [])
            if not isinstance(notes, list):
                notes = []
            notes.append(note)
            doc[json_field] = notes
            doc[count_field] = len(notes)

            owners = doc.get(owner_field, [])
            if not isinstance(owners, list):
                owners = []

            if owner not in owners:
                owners.append(owner)
                doc[owner_field] = owners

            self._set_doc(doc_id, doc)

            # Indexing
            if owner not in doc.get(owner_field, []) or True:
                indexed_id = doc_id[:-5] if doc_id.endswith(":meta") else doc_id
                index_key = f"{collection}:idx:file:note_owners:{owner.lower()}"
                r.sadd(index_key, indexed_id)

                registry_key = f"{collection}:reg:file:note_owners"
                r.sadd(registry_key, index_key)

                associated_pools = r.smembers(f"{collection}:pools")
                for p_id in associated_pools:
                    p_id = p_id.decode() if isinstance(p_id, bytes) else p_id
                    pool_coll = f"global:pool:{p_id}"
                    pool_index_key = f"{pool_coll}:idx:file:note_owners:{owner.lower()}"
                    r.sadd(pool_index_key, indexed_id)
                    pool_registry_key = f"{pool_coll}:reg:file:note_owners"
                    r.sadd(pool_registry_key, pool_index_key)

            return note
        except Exception as e:
            logging.error(f"NoteService: Error adding file note to {file_id}: {e}")
            return None

    def update_file_note(self, collection, file_id, note_id, text):
        """Updates an existing file note's text."""
        collection = _normalize_collection(collection, file_id)
        doc_id = self._resolve_file_id(collection, file_id)
        json_field = "notes"

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return None
            notes = doc.get(json_field, [])
            for note in notes:
                if note["id"] == note_id:
                    note["text"] = text
                    note["timestamp"] = int(time.time() * 1000)
                    doc[json_field] = notes
                    self._set_doc(doc_id, doc)
                    return note
            return None
        except Exception as e:
            logging.error(f"NoteService: Error updating file note {note_id}: {e}")
            return None

    def remove_file_note(self, collection, file_id, note_id):
        """Removes a file note and updates indices if necessary."""
        collection = _normalize_collection(collection, file_id)
        r = self.r
        doc_id = self._resolve_file_id(collection, file_id)
        json_field = "notes"
        count_field = "note_count"
        owner_field = "note_owners"

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return False
            notes = doc.get(json_field, [])
            new_notes = [n for n in notes if n["id"] != note_id]

            if len(new_notes) == len(notes):
                return False

            doc[json_field] = new_notes
            doc[count_field] = len(new_notes)

            remaining_owners = set(n["owner"] for n in new_notes)
            old_owners = set(n["owner"] for n in notes)
            removed_owners = old_owners - remaining_owners

            doc[owner_field] = list(remaining_owners)
            self._set_doc(doc_id, doc)

            indexed_id = doc_id[:-5] if doc_id.endswith(":meta") else doc_id
            for owner in removed_owners:
                index_key = f"{collection}:idx:file:note_owners:{owner.lower()}"
                r.srem(index_key, indexed_id)
                associated_pools = r.smembers(f"{collection}:pools")
                for p_id in associated_pools:
                    p_id = p_id.decode() if isinstance(p_id, bytes) else p_id
                    pool_coll = f"global:pool:{p_id}"
                    pool_index_key = f"{pool_coll}:idx:file:note_owners:{owner.lower()}"
                    r.srem(pool_index_key, indexed_id)

            return True
        except Exception as e:
            logging.error(f"NoteService: Error removing file note {note_id}: {e}")
            return False

    def get_file_notes(self, collection, file_id):
        """Returns all notes for a file."""
        collection = _normalize_collection(collection, file_id)
        doc_id = self._resolve_file_id(collection, file_id)
        json_field = "notes"
        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return []
            return doc.get(json_field, [])
        except:
            return []

    # --- Bin_sim pair notes ---
    #
    # A bin_sim pair doc lives directly at its sid (no :meta suffix, per
    # bin_sim_service), and unlike a func/file id, that sid IS the origin
    # collection -- a pool-scope pair is its own separately-built document,
    # not a reference back to a shared origin doc. So `collection` here must
    # be the caller's exact pair_collection (matching the sid's own prefix),
    # never resolved through resolve_origin_collection.

    def _resolve_bin_sim_id(self, sid):
        return sid

    def add_bin_sim_note(self, collection, sid, text, owner="user"):
        """Adds a note to a bin_sim pair and updates indices."""
        r = self.r
        text = text.strip()
        if not text:
            return None

        doc_id = self._resolve_bin_sim_id(sid)
        note = {
            "id": str(uuid.uuid4()),
            "text": text,
            "owner": owner,
            "author": access_service.current_user(),
            "timestamp": int(time.time() * 1000),
        }

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                logging.error(f"NoteService: bin_sim document {doc_id} not found.")
                return None

            json_field = "notes"
            count_field = "note_count"
            owner_field = "note_owners"

            notes = doc.get(json_field, [])
            if not isinstance(notes, list):
                notes = []
            notes.append(note)
            doc[json_field] = notes
            doc[count_field] = len(notes)

            owners = doc.get(owner_field, [])
            if not isinstance(owners, list):
                owners = []
            if owner not in owners:
                owners.append(owner)
                doc[owner_field] = owners

            self._set_doc(doc_id, doc)

            index_key = f"{collection}:idx:bin_sim:note_owners:{owner.lower()}"
            r.sadd(index_key, doc_id)
            r.sadd(f"{collection}:reg:bin_sim:note_owners", index_key)

            return note
        except Exception as e:
            logging.error(f"NoteService: Error adding bin_sim note to {sid}: {e}")
            return None

    def update_bin_sim_note(self, collection, sid, note_id, text):
        """Updates an existing bin_sim pair note's text."""
        doc_id = self._resolve_bin_sim_id(sid)
        json_field = "notes"

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return None
            notes = doc.get(json_field, [])
            for note in notes:
                if note["id"] == note_id:
                    note["text"] = text
                    note["timestamp"] = int(time.time() * 1000)
                    doc[json_field] = notes
                    self._set_doc(doc_id, doc)
                    return note
            return None
        except Exception as e:
            logging.error(f"NoteService: Error updating bin_sim note {note_id}: {e}")
            return None

    def remove_bin_sim_note(self, collection, sid, note_id):
        """Removes a bin_sim pair note and updates indices if necessary."""
        r = self.r
        doc_id = self._resolve_bin_sim_id(sid)
        json_field = "notes"
        count_field = "note_count"
        owner_field = "note_owners"

        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return False
            notes = doc.get(json_field, [])
            new_notes = [n for n in notes if n["id"] != note_id]

            if len(new_notes) == len(notes):
                return False

            doc[json_field] = new_notes
            doc[count_field] = len(new_notes)

            remaining_owners = set(n["owner"] for n in new_notes)
            old_owners = set(n["owner"] for n in notes)
            removed_owners = old_owners - remaining_owners

            doc[owner_field] = list(remaining_owners)
            self._set_doc(doc_id, doc)

            for owner in removed_owners:
                index_key = f"{collection}:idx:bin_sim:note_owners:{owner.lower()}"
                r.srem(index_key, doc_id)

            return True
        except Exception as e:
            logging.error(f"NoteService: Error removing bin_sim note {note_id}: {e}")
            return False

    def get_bin_sim_notes(self, collection, sid):
        """Returns all notes for a bin_sim pair."""
        doc_id = self._resolve_bin_sim_id(sid)
        try:
            doc = self._get_doc(doc_id)
            if not doc:
                return []
            return doc.get("notes", [])
        except:
            return []

    # --- Binary cluster notes ---
    # A rebuild rewrites every cluster meta, so cluster notes live in a
    # `{collection}:cluster_notes` sidecar under the same field as the tag
    # sidecar (`bin_cluster:{algo}:{uuid}`). The client passes the
    # self-qualifying key `{collection}:bin_cluster:{algo}:{uuid}`.

    @staticmethod
    def split_cluster_key(key):
        coll, sep, rest = (key or "").partition(":bin_cluster:")
        if not (coll and sep and rest.rpartition(":")[2]):
            return None, None
        return f"{coll}:cluster_notes", f"bin_cluster:{rest}"

    def get_cluster_notes(self, key):
        hkey, field = self.split_cluster_key(key)
        if not hkey:
            return []
        raw = self.r.hget(hkey, field)
        return json.loads(raw) if raw else []

    def _write_cluster_notes(self, key, notes):
        hkey, field = self.split_cluster_key(key)
        if notes:
            self.r.hset(hkey, field, json.dumps(notes))
        else:
            self.r.hdel(hkey, field)

    # ponytail: read-modify-write without WATCH; analysts rarely race on one cluster.
    def add_cluster_note(self, key, text, owner="user"):
        text = (text or "").strip()
        if not text or not self.split_cluster_key(key)[0]:
            return None
        note = {
            "id": str(uuid.uuid4()),
            "text": text,
            "owner": owner,
            "author": access_service.current_user(),
            "timestamp": int(time.time() * 1000),
        }
        self._write_cluster_notes(key, self.get_cluster_notes(key) + [note])
        return note

    def update_cluster_note(self, key, note_id, text):
        notes = self.get_cluster_notes(key)
        for note in notes:
            if note["id"] == note_id:
                note["text"] = text
                note["timestamp"] = int(time.time() * 1000)
                self._write_cluster_notes(key, notes)
                return note
        return None

    def remove_cluster_note(self, key, note_id):
        notes = self.get_cluster_notes(key)
        kept = [n for n in notes if n["id"] != note_id]
        if len(kept) == len(notes):
            return False
        self._write_cluster_notes(key, kept)
        return True


note_service = NoteService()
