"""Prune only confirmed, single-SHA Core Edge versions after a manual publish."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

API = "orgs/openexch/packages/container/core-package/versions"
IMAGE = "ghcr.io/openexch/core-package"
SHA = re.compile("[0-9a-f]{40}")
DIGEST = re.compile("sha256:[0-9a-f]{64}")


def run(*args):
    return subprocess.check_output(args, text=True)


def active_inventory(value):
    items = {s.strip() for s in value.split(",")}
    if not all(SHA.fullmatch(s) for s in items):
        raise ValueError("Expected a complete comma-separated list of active Core SHAs")
    return items


def read_package(digest):
    if not DIGEST.fullmatch(digest):
        raise ValueError("Unexpected registry digest")
    manifest = json.loads(run("oras", "manifest", "fetch", IMAGE + "@" + digest))
    if manifest.get("artifactType") != "application/vnd.openexchange.component.v1+json":
        return {}
    layer, = [entry for entry in manifest["layers"]
              if entry["mediaType"] == "application/vnd.openexchange.manifest.v1+json"]
    blob = layer["digest"]
    if not DIGEST.fullmatch(blob):
        raise ValueError("Unexpected package manifest digest")
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "manifest.json"
        run("oras", "blob", "fetch", "--output", str(out), IMAGE + "@" + blob)
        data = out.read_bytes()
    if "sha256:" + hashlib.sha256(data).hexdigest() != blob:
        raise ValueError("Package manifest digest mismatch")
    return json.loads(data)


def candidates(versions, active, published):
    edges = []
    known = set()
    for key in ("id", "name"):
        if len({v[key] for v in versions}) != len(versions):
            raise ValueError("Duplicate GHCR version, refusing cleanup")
    for v in versions:
        tags = v["metadata"]["container"]["tags"]
        if len(tags) != 1 or not SHA.fullmatch(tags[0]):
            continue
        sha = tags[0]
        m = read_package(v["name"])
        if m.get("repo") != "core" or m.get("sha") != sha:
            continue
        if sha in known:
            raise ValueError("Duplicate package SHA, refusing cleanup")
        known.add(sha)
        if (m.get("channel") == "edge" and m.get("tag") == "" and
                m.get("version") == "" and m.get("ref") == "refs/heads/main"):
            edges.append((v["created_at"], int(v["id"]), sha, v["name"]))
    if not active.union({published}) <= known:
        raise ValueError("Inventory or published SHA missing from GHCR, refusing cleanup")
    # GitHub emits UTC timestamps. Keep active older versions in addition to the latest five.
    return [row for row in sorted(edges, reverse=True)[5:] if row[2] not in active and row[2] != published]


def prune(active, published):
    pages = json.loads(run("gh", "api", "--paginate", "--slurp", API + "?per_page=100"))
    for _, version, sha, digest in candidates([v for page in pages for v in page], active, published):
        path = f"{API}/{version}"
        current = json.loads(run("gh", "api", path))
        if current["name"] != digest or current["metadata"]["container"]["tags"] != [sha]:
            raise ValueError("Version changed during cleanup")
        # A later release can reuse the Edge SHA without changing its registry manifest.
        refs = run("git", "ls-remote", "--tags", "origin").splitlines()
        if not refs or sha in {line.split()[0] for line in refs}:
            print("Keeping Git-tagged SHA or unavailable tag inventory", sha)
            continue
        print("Removing old inactive Core Edge", sha, version, flush=True)
        run("gh", "api", "--method", "DELETE", path)


if __name__ == "__main__":
    if (os.environ["GITHUB_REPOSITORY"] != "openexch/core" or
            os.environ["GITHUB_RUN_ATTEMPT"] != "1" or
            os.environ["GITHUB_EVENT_NAME"] != "workflow_dispatch" or
            os.environ["GITHUB_REF"] != "refs/heads/main"):
        raise SystemExit("Expected a manual Core main workflow")
    prune(active_inventory(os.environ["ACTIVE_SHAS"]), os.environ["SOURCE_SHA"])
