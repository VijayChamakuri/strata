import argparse
import contextlib
from datetime import datetime, timezone
from html import escape
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
from threading import Thread
import time
from urllib.error import URLError
from urllib.request import urlopen

METRICS = {
    "strata_raft_term": "term",
    "strata_raft_role": "role",
    "strata_raft_commit_index": "commit_index",
    "strata_membership_voters": "voters",
}


def collect(hosts, launched, last_write, now):
    members = []
    for node, host in enumerate(hosts, 1):
        member = {"id": node, "health": "unreachable"}
        try:
            with urlopen(f"http://{host}:9201/metrics", timeout=1) as response:
                for line in response:
                    name, _, value = line.decode().partition(" ")
                    if name in METRICS:
                        member[METRICS[name]] = int(value)
            if all(key in member for key in METRICS.values()):
                member["health"] = "up"
        except (TimeoutError, URLError):
            pass
        members.append(member)
    leaders = [m for m in members if m.get("role") == 2 and m["health"] == "up"]
    leader = max(leaders, key=lambda m: m["term"], default=None)
    has_quorum = leader is not None and sum(
        m["health"] == "up" and m["term"] == leader["term"] for m in members
    ) > leader["voters"] // 2
    return {
        "observed_at": now.isoformat(),
        "health": "healthy" if has_quorum else "degraded",
        "leader": leader["id"] if leader else None,
        "term": max((m.get("term", 0) for m in members), default=0),
        "commit_index": leader["commit_index"] if leader else None,
        "uptime_seconds": int((now - launched).total_seconds()),
        "last_write_at": last_write,
        "members": members,
    }


def page(status):
    def cell(value):
        return "—" if value is None else escape(str(value))

    rows = "".join(
        "<tr>" + "".join(f"<td>{cell(member.get(key))}</td>"
                         for key in ("id", "health", "term", "commit_index")) + "</tr>"
        for member in status["members"]
    )
    labels = {
        "health": "Health", "leader": "Leader", "term": "Term",
        "commit_index": "Commit index", "uptime_seconds": "Uptime (seconds)",
        "last_write_at": "Last acknowledged write (UTC)",
    }
    values = "".join(
        f"<dt>{label}</dt><dd>{cell(status[key])}</dd>" for key, label in labels.items()
    )
    return f"""<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Strata cluster status</title>
<style>
  body {{ margin: 2rem auto; padding: 0 1rem; max-width: 52rem;
          font: 1rem / 1.5 system-ui, sans-serif; color: #19241f; background: #f5f7f5; }}
  h1 {{ margin-bottom: 0; }} p {{ margin-top: .4rem; }}
  dl {{ display: grid; grid-template-columns: 1fr 1fr; gap: .5rem; }}
  dd {{ margin: 0; overflow-wrap: anywhere; }}
  table {{ width: 100%; border-collapse: collapse; }}
  th, td {{ padding: .5rem; text-align: left; border-bottom: 1px solid #ccd6ce; }}
  a {{ color: #165541; }}
</style>
<main>
<h1>Strata cluster status</h1>
<p>Observed at <time>{cell(status['observed_at'])}</time></p>
<dl>{values}</dl>
<table>
  <thead><tr><th>Member</th><th>Health</th><th>Term</th><th>Commit index</th></tr></thead>
  <tbody>{rows}</tbody>
</table>
<p><a href="status.json">Status JSON</a></p>
</main>
</html>
"""


def refresh(hosts, launched, directory, bucket):
    last_write = None
    upload_due = 0
    while True:
        now = datetime.now(timezone.utc)
        for host in hosts:
            try:
                write = subprocess.run(
                    ["docker", "exec", "strata", "strata", "kv", "put", f"{host}:7101",
                     "public-status", now.isoformat()],
                    timeout=3, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                if write.returncode == 0:
                    last_write = datetime.now(timezone.utc).isoformat()
                    break
            except subprocess.TimeoutExpired:
                pass
        status = collect(hosts, launched, last_write, datetime.now(timezone.utc))
        files = {"index.html": page(status), "status.json": json.dumps(status) + "\n"}
        for name, content in files.items():
            tmp = directory / f"{name}.tmp"
            tmp.write_text(content)
            tmp.replace(directory / name)
        if time.monotonic() >= upload_due:
            for name in files:
                with contextlib.suppress(subprocess.TimeoutExpired):
                    subprocess.run(
                        ["aws", "s3", "cp", str(directory / name), f"s3://{bucket}/status/{name}"],
                        timeout=10, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    )
            upload_due = time.monotonic() + 3600
        time.sleep(15)


class ReadOnly(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(2)
        super().setup()

    def log_message(self, *_):
        pass

    def do_HEAD(self):
        self.serve(False)

    def do_GET(self):
        self.serve(True)

    def serve(self, body):
        files = {
            "/": ("index.html", "text/html; charset=utf-8"),
            "/index.html": ("index.html", "text/html; charset=utf-8"),
            "/status.json": ("status.json", "application/json"),
        }
        if self.path not in files:
            self.send_error(404)
            return
        name, content_type = files[self.path]
        try:
            payload = (self.server.directory / name).read_bytes()
        except FileNotFoundError:
            self.send_error(503)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if body:
            self.wfile.write(payload)


def main():
    args = argparse.ArgumentParser()
    args.add_argument("bucket")
    args.add_argument("launched")
    args.add_argument("hosts", nargs=3)
    config = args.parse_args()
    directory = Path("/var/lib/strata-status")
    directory.mkdir(exist_ok=True)
    launched = datetime.fromisoformat(config.launched.replace("Z", "+00:00"))
    Thread(target=refresh, args=(config.hosts, launched, directory, config.bucket), daemon=True).start()
    server = HTTPServer(("0.0.0.0", 80), ReadOnly)
    server.directory = directory
    server.serve_forever()


if __name__ == "__main__":
    main()
