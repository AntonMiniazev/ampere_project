"""Plan and promote the coordinated Ampere v2 images."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import time

# Each component folder triggers automatic builds. Also list every shared Docker
# context input here so a release cannot reuse an image after those files change.
WORKSPACE_INPUTS = (
    "pyproject.toml", "uv.lock", "README.md",
    "docker/ampere_bootstrap/pyproject.toml",
    "docker/ampere_generator/pyproject.toml",
    "docker/ampere_raw/pyproject.toml",
)
CONTRACT_INPUTS = (
    "tools/__init__.py",
    "tools/contracts/__init__.py",
    "tools/contracts/ampere_contract.py",
    "tools/contracts/ampere_tables.json",
)
BRONZE_STREAMING = "docker/ampere_bronze_spark_streaming"
IMAGES = {
    "ampere-bootstrap": ("docker/ampere_bootstrap", WORKSPACE_INPUTS + CONTRACT_INPUTS),
    "ampere-generator": ("docker/ampere_generator", WORKSPACE_INPUTS),
    "ampere-bronze": (
        "docker/ampere_bronze",
        CONTRACT_INPUTS + ("tools/contracts/spark_conformance.py", "tools/contracts/publications.py", BRONZE_STREAMING),
    ),
    "ampere-dbt": (
        "docker/ampere_dbt",
        CONTRACT_INPUTS + ("tools/contracts/duckdb_conformance.py", "tools/contracts/publications.py"),
    ),
    "ampere-raw": (
        "docker/ampere_raw",
        CONTRACT_INPUTS + ("tools/contracts/spark_conformance.py",),
    ),
}
# Published by the old workflow, before input fingerprints were introduced.
BASELINE = "v1.2.14"


def git(*args):
    """Read repository metadata."""
    return subprocess.check_output(["git", *args])


def fingerprint(image, rev):
    """Hash paths, Git file modes and blob IDs for an image's build inputs."""
    folder, shared = IMAGES[image]
    tree = git("ls-tree", "-r", "-z", rev, "--", folder, ".dockerignore", *shared)
    return hashlib.sha256(tree).hexdigest()


def inspect(ref):
    """Resolve a registry digest and distinguish absent tags from registry errors."""
    result = subprocess.run(
        ["docker", "buildx", "imagetools", "inspect", ref, "--format", "{{.Manifest.Digest}}"],
        capture_output=True, text=True,
    )
    if result.returncode:
        if re.search(r"not found|manifest unknown", result.stderr, re.IGNORECASE):
            return None
        raise RuntimeError(result.stderr.strip())
    digest = result.stdout.strip()
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError(f"Invalid digest for {ref}")
    return digest


def write_summary(lines):
    """Append details to the Actions run summary."""
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def get_matrix(rev, base=None, image=None, reuse_owner=None):
    """Select components from folder changes or an explicit image request."""
    changed = git("diff", "--name-only", "-z", base, rev).decode().split("\0") if base else []
    matrix = [
        {"image": name, "folder": folder, "fingerprint": fingerprint(name, rev)}
        for name, (folder, _) in IMAGES.items()
        if name == image or (image is None and any(
            path.startswith(folder + "/") or (name == "ampere-bronze" and path.startswith(BRONZE_STREAMING + "/"))
            for path in changed
        ))
    ]
    if not reuse_owner:
        return matrix
    builds = []
    for entry in matrix:
        name = entry["image"]
        package = f"ghcr.io/{reuse_owner.lower()}/{name}"
        digest = release_image_digest(package, name, rev)
        if digest:
            write_summary([f"Reusing verified image `{package}@{digest}`"])
        else:
            builds.append(entry)
    return builds


def candidate_build_active(head):
    """Check push and manual builds for this PR head, excluding the PR job itself."""
    path = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/build-ampere-v2-images.yml/runs"
    data = json.loads(subprocess.check_output(["gh", "api", f"{path}?head_sha={head}&per_page=100"]))
    return any(
        run["event"] in {"push", "workflow_dispatch"} and run["status"] != "completed"
        for run in data["workflow_runs"]
    )


def check_candidates(commit, base, owner, head=None):
    """Wait for branch publication while verifying the proposed merge's exact inputs."""
    changed = [name for name in IMAGES if fingerprint(name, commit) != fingerprint(name, base)]
    deadline = time.monotonic() + 15 * 60
    missing = [
        name for name in changed
        if release_image_digest(f"ghcr.io/{owner.lower()}/{name}", name, commit) is None
    ]
    if missing and head:
        # Allow the push run to appear before polling. Recheck GHCR after it finishes.
        print("Waiting for candidate publication:", ", ".join(missing), flush=True)
        while time.monotonic() < deadline:
            time.sleep(15)
            active = candidate_build_active(head)
            missing = [
                name for name in missing
                if not inspect(f"ghcr.io/{owner.lower()}/{name}:ci-input-{fingerprint(name, commit)}")
            ]
            if not missing or not active:
                break
    if missing:
        raise SystemExit("Build candidates for these PR inputs: " + ", ".join(missing))


def release_image_digest(package, image, rev):
    """Find a verified candidate or a matching published release."""
    key = fingerprint(image, rev)
    digest = inspect(f"{package}:ci-input-{key}")
    if digest:
        return digest
    floor = tuple(map(int, BASELINE[1:].split(".")))
    for tag in git("tag", "--sort=-version:refname", "--list", "v*").decode().splitlines():
        if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
            continue
        if tuple(map(int, tag[1:].split("."))) < floor:
            continue
        if fingerprint(image, tag) == key and (digest := inspect(f"{package}:{tag}")):
            return digest
    return None


def promote(rev, version, owner):
    """Publish versioned aliases after resolving the entire image set."""
    packages = {name: f"ghcr.io/{owner.lower()}/{name}" for name in IMAGES}
    digests = {package: release_image_digest(package, name, rev) for name, package in packages.items()}
    missing = [package for package, digest in digests.items() if digest is None]
    if missing:
        raise SystemExit("Build candidates for this release commit before retrying: " + ", ".join(missing))
    existing = {package: inspect(f"{package}:{version}") for package in digests}
    for package, digest in digests.items():
        if existing[package] is not None and existing[package] != digest:
            raise SystemExit(f"{package}:{version} already points to a different digest")
    for package, digest in digests.items():
        target = f"{package}:{version}"
        if existing[package] is None:
            subprocess.run(
                ["docker", "buildx", "imagetools", "create", "--prefer-index=false",
                 "--tag", target, f"{package}@{digest}"],
                check=True,
            )
        if inspect(target) != digest:
            raise SystemExit(f"Registry digest verification failed for {target}")
    write_summary([f"- `{package}:{version}` → `{digest}`" for package, digest in digests.items()])


def main():
    """Provide the small CLI used by the two Ampere v2 workflows."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("commit")
    plan.add_argument("--reuse-owner")
    selector = plan.add_mutually_exclusive_group(required=True)
    selector.add_argument("--base")
    selector.add_argument("--image", choices=IMAGES)
    resolve = commands.add_parser("digest")
    resolve.add_argument("ref")
    promote_args = commands.add_parser("promote")
    promote_args.add_argument("commit")
    promote_args.add_argument("version")
    promote_args.add_argument("owner")
    gate = commands.add_parser("check")
    gate.add_argument("commit")
    gate.add_argument("base")
    gate.add_argument("owner")
    gate.add_argument("--head")
    args = parser.parse_args()
    if args.command == "plan":
        print(json.dumps(get_matrix(args.commit, args.base, args.image, args.reuse_owner), separators=(",", ":")))
    elif args.command == "digest":
        print(inspect(args.ref) or "")
    elif args.command == "promote":
        promote(args.commit, args.version, args.owner)
    else:
        check_candidates(args.commit, args.base, args.owner, args.head)


if __name__ == "__main__":
    main()
