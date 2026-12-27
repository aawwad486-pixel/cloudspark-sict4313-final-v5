#!/usr/bin/env python3
"""Drive the running service over HTTP, as a browser would, and keep the evidence.

Uploads the dataset, waits for profiling, runs the preparation and the four
analytics tasks, downloads every output through the interface's own links, and
saves each job record as JSON. Exits non-zero if any step fails.

    python scripts/cloud_run.py --dataset data/raw/online_retail_ii.csv
"""

from __future__ import annotations

import argparse
import html
import json
import re
import sys
import time
from pathlib import Path

import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent

TASKS = [
    ("supervised", {}),
    ("kmeans", {"k": "4"}),
    ("kmeans", {"auto_k": "1"}),
    ("fpgrowth", {"min_support": "0.02", "min_confidence": "0.3"}),
    ("timeagg", {}),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--dataset", default="data/raw/online_retail_ii.csv")
    parser.add_argument("--out", default="data/evidence")
    parser.add_argument("--timeout", type=int, default=1800, help="seconds allowed per job")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    base = args.url.rstrip("/")
    summary: dict = {"health": requests.get(f"{base}/healthz", timeout=30).json(), "jobs": [], "checks": []}
    print("service:", summary["health"], flush=True)
    failures = 0

    def check(name: str, passed: bool, detail: str) -> None:
        nonlocal failures
        failures += not passed
        summary["checks"].append({"name": name, "passed": passed, "detail": detail})
        print(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}", flush=True)

    def upload(name: str, data) -> requests.Response:
        return requests.post(f"{base}/datasets/upload", files={"file": (name, data)},
                             allow_redirects=False, timeout=900)

    def finish(job_id: str, label: str) -> None:
        deadline = time.time() + args.timeout
        job = {}
        while time.time() < deadline:
            job = requests.get(f"{base}/api/jobs/{job_id}", timeout=30).json()
            if job["state"] in ("completed", "failed"):
                break
            time.sleep(2)
        (out / f"{label}.json").write_text(json.dumps(job, indent=2, default=str))
        master = (job.get("metrics") or {}).get("spark_master")
        check(label, job.get("state") == "completed",
              f"{job.get('state')} in {job.get('duration_s')} s on {master} {(job.get('error') or '')[-300:]}")
        summary["jobs"].append({"label": label, "id": job_id, "state": job.get("state"),
                                "duration_s": job.get("duration_s"), "app_id": job.get("app_id"),
                                "spark_master": master})
        page = requests.get(f"{base}/jobs/{job_id}", timeout=60).text
        links = sorted(set(re.findall(r'href="(/download/[^"]+)"', page)))
        for link in links:
            reply = requests.get(base + html.unescape(link), timeout=300)
            check(f"{label} download", reply.status_code == 200 and len(reply.content) > 0,
                  f"{link} -> {reply.status_code}, {len(reply.content)} bytes")
        if job.get("state") == "completed" and not links:
            check(f"{label} download", False, "the job page shows no download link")

    reply = upload("notes.txt", b"hello")
    check("reject unsupported type", reply.headers.get("Location", "").rstrip("/") in ("", base), "notes.txt")
    reply = upload("malformed.csv", b"a,b,c\n1,2,3\n1,2\n")
    check("reject malformed CSV", "/datasets/" not in reply.headers.get("Location", ""), "row with 2 of 3 fields")

    with open(args.dataset, "rb") as handle:
        reply = upload("online_retail_II.csv", handle)
    location = reply.headers.get("Location", "")
    if "/datasets/" not in location:
        check("upload dataset", False, f"{reply.status_code} {location}")
        (out / "summary.json").write_text(json.dumps(summary, indent=2))
        return 1
    dataset_id = location.rstrip("/").rsplit("/", 1)[-1]
    check("upload dataset", True, dataset_id)
    summary["dataset_id"] = dataset_id
    (out / "dataset_id.txt").write_text(dataset_id)

    newest = requests.get(f"{base}/api/jobs", timeout=30).json()["jobs"][0]
    finish(newest["id"], "profile")
    reply = requests.post(f"{base}/datasets/{dataset_id}/prep", allow_redirects=False, timeout=60)
    finish(reply.headers["Location"].rsplit("/", 1)[-1], "prep")
    for task, form in TASKS:
        reply = requests.post(f"{base}/datasets/{dataset_id}/jobs", data={"job_type": task, **form},
                              allow_redirects=False, timeout=60)
        finish(reply.headers["Location"].rsplit("/", 1)[-1], f"{task}-auto" if "auto_k" in form else task)

    sys.path.insert(0, str(PROJECT_ROOT))
    from cloudspark.config import get_settings
    from cloudspark.storage import build_storage

    storage = build_storage(get_settings())
    keys = storage.list_keys("")
    (out / "stored_objects.txt").write_text(
        f"backend={storage.backend} root={storage.spark_uri('')}\n" + "\n".join(keys) + "\n")
    summary["stored_objects"] = len(keys)
    summary["dataset_uri"] = storage.spark_uri(f"datasets/{dataset_id}/raw.csv")
    (out / "dataset_uri.txt").write_text(summary["dataset_uri"])
    summary["failures"] = failures
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(f"{failures} failure(s); evidence in {out}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
