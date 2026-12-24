"""Snapshot collector with crash-safe two-destination archiving.

Order of operations per snapshot (this ordering is the reliability core):
  1. Fetch + validate. Nothing is stored for an invalid snapshot.
  2. Write the raw gzip file and a manifest entry with status "github"
     into the data-repo checkout, commit, and PUSH. Only a confirmed
     push makes the snapshot durable.
  3. Upload the same file to Telegram.
  4. Update the manifest entry to status "complete" with the Telegram
     ids, commit, and push again.

A snapshot counts as archived only at status "complete". Retries resume
from the manifest state instead of starting over:
  - complete        -> skip (dedup against all stored snapshots)
  - github (pending)-> re-confirm remote durability (push + verify
                       the entry and file exist on the remote), then
                       upload the stored file to Telegram and finalize;
                       never re-fetch, re-store, or upload on the word
                       of local state alone
  - absent          -> full cycle above
The only unavoidable duplicate window is a crash after Telegram
accepted an upload but before step 4's push lands; the retry then
uploads the same file once more. Data loss is not possible in that
window, only a duplicate Telegram message.
"""

import gzip
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

URL = ("https://www.binance.com/bapi/capital/v1/public/future/common/"
       "strategy/landing-page/queryTopStrategy")
BODY = {"strategyType": 2, "sort": "roi", "page": 1, "rows": 1000}
PAGE_ROWS = 1000   # Binance caps rows (5000+ HTTP 500 since 2026-12-23; 1000/page since 2026-12-24)
MAX_TOTAL = 20000  # sanity cap on the full marketplace size
DATA = os.environ.get("DATA_DIR", "data-repo")
MANIFEST = os.path.join(DATA, "manifest.jsonl")
MIN_BOTS = int(os.environ.get("MIN_BOTS", "1000"))


# ---------------------------------------------------------------- fetch

def _fetch_page(page):
    body = dict(BODY, page=page, rows=PAGE_ROWS)
    req = urllib.request.Request(
        URL, data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "x/1"},
        method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        p = json.loads(r.read().decode())
    if not isinstance(p, dict) or p.get("code") != "000000" \
            or p.get("success") is not True:
        raise RuntimeError("bad response envelope (page %d)" % page)
    return p


def fetch():
    # Paginated union, fail-closed: same total on every page,
    # len(union) == total == unique strategyIds (checked below).
    # One full retry covers the list shifting mid-fetch.
    last_error = None
    for _attempt in range(2):
        try:
            first = _fetch_page(1)
            total = first.get("total")
            if isinstance(total, bool) or not isinstance(total, int):
                raise RuntimeError("total is not an int")
            if total > MAX_TOTAL:
                raise RuntimeError(
                    "total exceeds cap; refusing partial archive")
            data = list(first.get("data") or [])
            # Binance may silently cap page size below requested rows
            # (2026-12-24: rows=2000 returned 1000/page); derive the
            # effective page size from page 1.
            eff = len(data) if 0 < len(data) < PAGE_ROWS else PAGE_ROWS
            pages = (total + eff - 1) // eff if total else 1
            for page in range(2, pages + 1):
                p = _fetch_page(page)
                if p.get("total") != total:
                    raise RuntimeError(
                        "page %d total %r != %r (list shifted mid-fetch)"
                        % (page, p.get("total"), total))
                data.extend(p.get("data") or [])
            break
        except Exception as exc:
            last_error = exc
    else:
        raise last_error
    if len(data) != total:
        raise RuntimeError("incomplete response: total=%r rows=%s"
                           % (total, len(data)))
    if total < MIN_BOTS:
        raise RuntimeError("only %d bots (< floor %d); refusing to archive "
                           "a likely-truncated snapshot" % (total, MIN_BOTS))
    ids = []
    for b in data:
        if not isinstance(b, dict) or not b.get("strategyId") \
                or not b.get("symbol"):
            raise RuntimeError("bot entry missing strategyId/symbol")
        ids.append(str(b["strategyId"]))
    if len(set(ids)) != total:
        raise RuntimeError("duplicate strategyIds in response")
    return data


def digest(rows):
    ordered = sorted(rows, key=lambda b: str(b.get("strategyId")))
    blob = json.dumps(ordered, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()


def pack(rows):
    raw = ("\n".join(json.dumps(b, sort_keys=True, separators=(",", ":"))
                     for b in rows) + "\n").encode()
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0, compresslevel=9) as gz:
        gz.write(raw)
    return buf.getvalue()


# ------------------------------------------------------------- manifest

def entries():
    """Load manifest entries. A malformed trailing line (crash during a
    legacy append) is reported and ignored instead of poisoning every
    future run; malformed lines elsewhere are fatal."""
    if not os.path.exists(MANIFEST):
        return []
    with open(MANIFEST) as fh:
        lines = [l for l in fh if l.strip()]
    out = []
    for i, line in enumerate(lines):
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            if i == len(lines) - 1:
                print("ignoring malformed trailing manifest line", flush=True)
            else:
                raise RuntimeError("manifest line %d is corrupt" % (i + 1))
    return out


def write_manifest(all_entries):
    """Atomic manifest rewrite: temp file + fsync + rename."""
    tmp = MANIFEST + ".tmp"
    with open(tmp, "w") as fh:
        for e in all_entries:
            fh.write(json.dumps(e, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, MANIFEST)


def write_file_atomic(dest, blob):
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    tmp = dest + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(blob)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, dest)


def is_complete(entry):
    # Entries written before the status field existed were only ever
    # appended after both destinations succeeded in the old ordering's
    # happy path; treat a missing status with telegram ids as complete.
    if entry.get("status") == "complete":
        return True
    return entry.get("status") is None and bool(
        (entry.get("telegram") or {}).get("file_id"))


# ------------------------------------------------------------------ git

def git(*args):
    return subprocess.run(["git", "-C", DATA] + list(args),
                          capture_output=True, text=True)


def _redact(text):
    # Git errors can echo the remote URL, which embeds DATA_TOKEN.
    return re.sub(r"https://[^@\s]+@", "https://***@",
                                text or "")


def git_checked(*args):
    result = git(*args)
    if result.returncode != 0:
        raise RuntimeError("git %s failed: %s"
                           % (args[0], _redact(result.stderr).strip()))
    return result


def push_data():
    """Commit any changes and push. Also pushes commits left ahead by a
    previously failed push (clean tree is not proof of being pushed)."""
    git_checked("config", "user.name", "github-actions[bot]")
    git_checked("config", "user.email",
                "41898282+github-actions[bot]@users.noreply.github.com")
    if git_checked("status", "--porcelain").stdout.strip():
        git_checked("add", "manifest.jsonl", "data")
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
        git_checked("commit", "-m", stamp)
    ahead = git("rev-list", "--count", "@{u}..HEAD")
    if ahead.returncode == 0 and ahead.stdout.strip() == "0":
        return  # nothing unpushed
    # ahead != 0, or no upstream configured: a push is required either way.
    first = git("push")
    if first.returncode == 0:
        return
    # Push rejected (remote moved): unshallow if needed, rebase, retry.
    shallow = git("rev-parse", "--is-shallow-repository")
    if shallow.returncode == 0 and shallow.stdout.strip() == "true":
        git_checked("fetch", "--unshallow")
    rebase = git("pull", "--rebase")
    if rebase.returncode != 0:
        git("rebase", "--abort")  # best effort; original error is raised
        raise RuntimeError("git push failed (%s); rebase failed: %s"
                           % (_redact(first.stderr).strip(),
                              _redact(rebase.stderr).strip()))
    git_checked("push")


# -------------------------------------------------------------- telegram

def tg_api(token, method, params):
    req = urllib.request.Request(
        "https://api.telegram.org/bot%s/%s" % (token, method),
        data=json.dumps(params).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        out = json.loads(r.read().decode())
    if not out.get("ok"):
        raise RuntimeError("telegram %s failed" % method)
    return out["result"]


def tg_upload(token, chat, name, blob, caption, thread=None):
    boundary = "----" + uuid.uuid4().hex
    fields = [("chat_id", str(chat)), ("caption", caption)]
    if thread:
        fields.append(("message_thread_id", str(thread)))
    parts = [("--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n"
              % (boundary, k, v)).encode() for k, v in fields]
    parts.append(("--%s\r\nContent-Disposition: form-data; name=\"document\"; "
                  "filename=\"%s\"\r\nContent-Type: application/gzip\r\n\r\n"
                  % (boundary, name)).encode())
    parts += [blob, ("\r\n--%s--\r\n" % boundary).encode()]
    req = urllib.request.Request(
        "https://api.telegram.org/bot%s/sendDocument" % token,
        data=b"".join(parts),
        headers={"Content-Type": "multipart/form-data; boundary=%s" % boundary},
        method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:
        out = json.loads(r.read().decode())
    if not out.get("ok"):
        raise RuntimeError("telegram upload failed")
    msg, doc = out["result"], out["result"].get("document") or {}
    if not doc.get("file_id") or doc.get("file_size") != len(blob):
        raise RuntimeError("telegram upload not verifiable "
                           "(file_id/file_size mismatch)")
    return {"message_id": msg.get("message_id"),
            "message_thread_id": msg.get("message_thread_id"),
            "file_id": doc.get("file_id"),
            "file_unique_id": doc.get("file_unique_id"),
            "file_size": doc.get("file_size")}


def ensure_topic(token, chat, all_entries, month):
    for e in reversed(all_entries):
        tg = e.get("telegram") or {}
        if tg.get("topic_month") == month and tg.get("message_thread_id"):
            return tg["message_thread_id"], False
    topic = tg_api(token, "createForumTopic", {"chat_id": chat, "name": month})
    return topic["message_thread_id"], True


# ----------------------------------------------------------------- core

def finalize_telegram(entry, all_entries, blob):
    """Upload to Telegram and mark the entry complete (with push).
    The entry must already be durable in the data repo (status github)."""
    token, chat = os.environ["TG_TOKEN"], os.environ["TG_CHAT"]
    month = entry["snapshot_utc"][:7]
    thread = (entry.get("telegram") or {}).get("message_thread_id")
    if os.environ.get("TG_TOPICS") == "1" and not thread:
        thread, created = ensure_topic(token, chat, all_entries, month)
        if created:
            # Persist the topic id before uploading so a retry reuses
            # this topic instead of creating a duplicate month topic.
            entry["telegram"] = {"message_thread_id": thread,
                                 "topic_month": month}
            write_manifest(all_entries)
            push_data()
    when = entry["snapshot_utc"].replace("T", " ")[:16]
    caption = "%s UTC\n%d\n%s\n#d%s" % (
        when, entry["bots"], entry["content_sha256"][:16],
        entry["snapshot_utc"][:10].replace("-", "_"))
    tg = tg_upload(token, chat, entry["filename"], blob, caption, thread)
    if thread:
        tg["topic_month"] = month
    entry["telegram"] = tg
    entry["status"] = "complete"
    entry["telegram_utc"] = datetime.now(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")
    write_manifest(all_entries)
    push_data()
    print("complete", entry["filename"], flush=True)


def verify_remote(entry):
    """Prove the entry and its file exist on the remote, not just in
    this workspace. A local status "github" entry left by a failed
    push is NOT durability; only the remote manifest counts."""
    git_checked("fetch", "origin", "main")
    shown = git_checked("show", "FETCH_HEAD:manifest.jsonl")
    remote = [json.loads(l) for l in shown.stdout.splitlines() if l.strip()]
    if not any(e.get("content_sha256") == entry["content_sha256"]
               for e in remote):
        raise RuntimeError("entry not on remote; refusing Telegram upload")
    blob = subprocess.run(
        ["git", "-C", DATA, "show", "FETCH_HEAD:" + entry["path"]],
        capture_output=True)
    if blob.returncode != 0:
        raise RuntimeError("snapshot file not on remote; refusing upload")
    if hashlib.sha256(blob.stdout).hexdigest() != entry["file_sha256"]:
        raise RuntimeError("remote file content hash mismatch; "
                           "refusing Telegram upload")


def resume_pending(all_entries):
    """Finish any snapshot stored in GitHub but not yet on Telegram.
    Runs before fetching new data so pending work is never starved.
    Durability is re-confirmed first: push anything unpushed (a retry
    in the same execution still holds local-only state), then verify
    each pending entry against the remote before any Telegram upload."""
    pending = [e for e in all_entries if not is_complete(e)]
    if not pending:
        return 0
    push_data()  # raises if still not durable; Telegram untouched
    done = 0
    for entry in pending:
        verify_remote(entry)
        dest = os.path.join(DATA, entry["path"])
        with open(dest, "rb") as fh:
            blob = fh.read()
        if hashlib.sha256(blob).hexdigest() != entry["file_sha256"]:
            raise RuntimeError("stored file corrupt: %s" % entry["path"])
        print("resuming pending snapshot", entry["filename"], flush=True)
        finalize_telegram(entry, all_entries, blob)
        done += 1
    return done


def once():
    # Flush any state a previous failed attempt left unpushed (e.g. a
    # "complete" mark) before trusting local manifest state at all.
    push_data()
    all_entries = entries()
    resume_pending(all_entries)

    rows = fetch()
    h = digest(rows)
    now = datetime.now(timezone.utc)
    print(now.strftime("%H:%M"), len(rows), h[:12], flush=True)
    if any(e.get("content_sha256") == h for e in all_entries):
        print("duplicate of an already-stored snapshot; skipping", flush=True)
        return

    blob = pack(rows)
    name = "%s_raw.jsonl.gz" % now.strftime("%Y-%m-%d_%H-%M")
    rel = os.path.join("data", now.strftime("%Y-%m"), name)
    if os.path.exists(os.path.join(DATA, rel)):
        # Same-minute collision with different content: disambiguate.
        name = "%s_raw.jsonl.gz" % now.strftime("%Y-%m-%d_%H-%M-%S")
        rel = os.path.join("data", now.strftime("%Y-%m"), name)
    write_file_atomic(os.path.join(DATA, rel), blob)
    entry = {"snapshot_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "bots": len(rows), "format": "raw-jsonl-gz-v2",
             "content_sha256": h,
             "file_sha256": hashlib.sha256(blob).hexdigest(),
             "file_bytes": len(blob), "filename": name, "path": rel,
             "status": "github", "telegram": None}
    all_entries.append(entry)
    write_manifest(all_entries)
    push_data()  # durable in GitHub before Telegram is touched
    print("stored in github", rel, len(blob), flush=True)
    finalize_telegram(entry, all_entries, blob)


def next_slot(after):
    c = after.replace(second=0, microsecond=0)
    while True:
        c += timedelta(minutes=1)
        if c.minute in (22, 52):
            return c


def main():
    if "--once" in sys.argv:
        once()
        return 0
    deadline = datetime.now(timezone.utc) + timedelta(
        minutes=int(os.environ.get("RUN_MINUTES", "330")))
    slots = failed = consecutive_failed = 0
    while True:
        slots += 1
        ok = False
        for attempt in range(3):
            try:
                once()
                ok = True
                break
            except Exception as exc:
                print("fail", attempt + 1, exc, flush=True)
                if attempt < 2 and datetime.now(timezone.utc) \
                        + timedelta(seconds=240) < deadline:
                    time.sleep(180)
                else:
                    break
        if ok:
            consecutive_failed = 0
        else:
            failed += 1
            consecutive_failed += 1
            print("::error::collection slot failed "
                  "(%d consecutive)" % consecutive_failed, flush=True)
        slot = next_slot(datetime.now(timezone.utc))
        if slot >= deadline:
            break
        time.sleep(max(0, (slot - datetime.now(timezone.utc)).total_seconds()))
    print("slots=%d failed=%d" % (slots, failed), flush=True)
    # Fail loudly when nothing worked or failures are repeating, so a
    # broken secret or blocked source shows as a red workflow (and the
    # chain step applies its failure delay) instead of silent green.
    if failed == slots or consecutive_failed >= 3:
        print("::error::%d/%d collection slots failed" % (failed, slots),
              flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
