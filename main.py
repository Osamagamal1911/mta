import gzip, hashlib, io, json, os, subprocess, sys, time, urllib.request, uuid
from datetime import datetime, timedelta, timezone

URL = ("https://www.binance.com/bapi/capital/v1/public/future/common/"
       "strategy/landing-page/queryTopStrategy")
BODY = {"strategyType": 2, "sort": "roi", "page": 1, "rows": 20000}
DATA = os.environ.get("DATA_DIR", "data-repo")
MANIFEST = os.path.join(DATA, "manifest.jsonl")


def fetch():
    req = urllib.request.Request(
        URL, data=json.dumps(BODY).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "x/1"},
        method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        p = json.loads(r.read().decode())
    if p.get("code") != "000000" or p.get("success") is not True:
        raise RuntimeError("bad response")
    data, total = p.get("data"), p.get("total")
    ids = [str(b.get("strategyId")) for b in data] if isinstance(data, list) else []
    if not isinstance(total, int) or len(data) != total or len(set(ids)) != total or total == 0:
        raise RuntimeError("incomplete response")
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


def entries():
    if not os.path.exists(MANIFEST):
        return []
    with open(MANIFEST) as fh:
        return [json.loads(l) for l in fh if l.strip()]


def tg_api(token, method, params):
    req = urllib.request.Request(
        "https://api.telegram.org/bot%s/%s" % (token, method),
        data=json.dumps(params).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        out = json.loads(r.read().decode())
    if not out.get("ok"):
        raise RuntimeError(method)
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
        raise RuntimeError("upload")
    msg, doc = out["result"], out["result"].get("document") or {}
    return {"message_id": msg.get("message_id"),
            "message_thread_id": msg.get("message_thread_id"),
            "file_id": doc.get("file_id"),
            "file_unique_id": doc.get("file_unique_id"),
            "file_size": doc.get("file_size")}


def git(*args):
    return subprocess.run(["git", "-C", DATA] + list(args),
                          capture_output=True, text=True)


def push_data():
    if git("status", "--porcelain").stdout.strip() == "":
        return
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email",
        "41898282+github-actions[bot]@users.noreply.github.com")
    git("add", "-A")
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    if git("commit", "-m", stamp).returncode != 0:
        raise RuntimeError("commit")
    if git("push").returncode != 0:
        git("pull", "--rebase")
        if git("push").returncode != 0:
            raise RuntimeError("push")


def once():
    rows = fetch()
    h = digest(rows)
    now = datetime.now(timezone.utc)
    old = entries()
    print(now.strftime("%H:%M"), len(rows), h[:12], flush=True)
    if old and old[-1].get("content_sha256") == h:
        print("unchanged", flush=True)
        return
    blob = pack(rows)
    name = "snapshot_%s_raw.jsonl.gz" % now.strftime("%Y%m%dT%H%M%SZ")
    token, chat = os.environ["TG_TOKEN"], os.environ["TG_CHAT"]
    thread, month = None, now.strftime("%Y-%m")
    if os.environ.get("TG_TOPICS") == "1":
        for e in reversed(old):
            tg = e.get("telegram") or {}
            if tg.get("topic_month") == month and tg.get("message_thread_id"):
                thread = tg["message_thread_id"]
                break
        if not thread:
            thread = tg_api(token, "createForumTopic",
                            {"chat_id": chat, "name": month})["message_thread_id"]
    caption = "%s UTC\n%d\n%s\n#d%s" % (
        now.strftime("%Y-%m-%d %H:%M"), len(rows), h[:16],
        now.strftime("%Y_%m_%d"))
    tg = tg_upload(token, chat, name, blob, caption, thread)
    if thread:
        tg["topic_month"] = month
    rel = os.path.join("data", now.strftime("%Y"), now.strftime("%m"),
                       now.strftime("%d"), name)
    dest = os.path.join(DATA, rel)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    with open(dest, "wb") as fh:
        fh.write(blob)
    entry = {"snapshot_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "bots": len(rows), "format": "raw-jsonl-gz-v2",
             "content_sha256": h,
             "file_sha256": hashlib.sha256(blob).hexdigest(),
             "file_bytes": len(blob), "filename": name, "path": rel,
             "telegram": tg}
    with open(MANIFEST, "a") as fh:
        fh.write(json.dumps(entry, sort_keys=True) + "\n")
    push_data()
    print("stored", name, len(blob), flush=True)


def next_slot(after):
    c = after.replace(second=0, microsecond=0)
    while True:
        c += timedelta(minutes=1)
        if c.minute in (22, 52):
            return c


def main():
    if "--once" in sys.argv:
        once()
        return
    deadline = datetime.now(timezone.utc) + timedelta(
        minutes=int(os.environ.get("RUN_MINUTES", "330")))
    while True:
        for attempt in range(3):
            try:
                once()
                break
            except Exception as exc:
                print("fail", attempt + 1, exc, flush=True)
                if attempt < 2:
                    time.sleep(180)
        slot = next_slot(datetime.now(timezone.utc))
        if slot >= deadline:
            return
        time.sleep(max(0, (slot - datetime.now(timezone.utc)).total_seconds()))


if __name__ == "__main__":
    main()
