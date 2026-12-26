"""Plan and promote the coordinated Ampere v2 images."""

import argparse
import hashlib
import json
import os
import re
import subprocess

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
IMAGES = {
    "ampere-bootstrap": ("docker/ampere_bootstrap", WORKSPACE_INPUTS + CONTRACT_INPUTS),
    "ampere-generator": ("docker/ampere_generator", WORKSPACE_INPUTS),
    "ampere-raw": (
        "docker/ampere_raw",
        CONTRACT_INPUTS + (
            "tools/contracts/spark_conformance.py",
            "docker/spark/connect_client/app/iceberg_housekeeping_connect.py",
            "docker/spark/connect_client/app/iceberg_maintenance.py",
        ),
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


def get_matrix(rev, base=None, image=None):
    """Select components from folder changes or an explicit image request."""
    changed = git("diff", "--name-only", "-z", base, rev).decode().split("\0") if base else []
    return [
        {"image": name, "folder": folder, "fingerprint": fingerprint(name, rev)}
        for name, (folder, _) in IMAGES.items()
        if name == image or (image is None and any(path.startswith(folder + "/") for path in changed))
    ]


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
    args = parser.parse_args()
    if args.command == "plan":
        print(json.dumps(get_matrix(args.commit, args.base, args.image), separators=(",", ":")))
    elif args.command == "digest":
        print(inspect(args.ref) or "")
    elif args.command == "promote":
        promote(args.commit, args.version, args.owner)
    else:
        missing = [
            image for image in IMAGES
            if fingerprint(image, args.commit) != fingerprint(image, args.base)
            and release_image_digest(f"ghcr.io/{args.owner.lower()}/{image}", image, args.commit) is None
        ]
        if missing:
            raise SystemExit("Build candidates for these PR inputs: " + ", ".join(missing))


if __name__ == "__main__":
    main()
