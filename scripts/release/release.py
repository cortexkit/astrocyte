#!/usr/bin/env python3
"""Checks for the release workflow and the release driver."""

import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib
import zipfile


CRATES = ("astrocyte-core", "astrocyte-module", "astrocyte-readers")
TARGETS = ("darwin-arm64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
ARCHIVES = {f"ck-astrocyte-{target}.zip" for target in TARGETS}
# The folder in the macOS ZIP. macOS shows this name in its permission windows.
APP = "Spending Tracker.app"
# Apple's ticket. It is in the app only after Apple has notarized it.
TICKET = f"{APP}/Contents/CodeResources"
WORKFLOW = ".github/workflows/release.yml"
# The documentation site takes a module's page from its release, under this name.
PAGE = "module-astrocyte.md"
CAUSES = "causes-astrocyte.json"
CAUSES_SOURCE = f"crates/astrocyte-module/test-vectors/{CAUSES}"
CHECKSUMMED = ARCHIVES | {PAGE, CAUSES}
ASSETS = CHECKSUMMED | {f"{name}.sha256" for name in CHECKSUMMED} | {"release-manifest.json"}


def semver(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", value
    ):
        raise ValueError(f"expected X.Y.Z without leading zeroes, got {value!r}")
    return tuple(map(int, value.split(".")))


def check_version(version, tags):
    proposed = semver(version)
    released = []
    for tag in tags.splitlines():
        if tag == "v" + version:
            raise ValueError(f"tag {tag} already exists")
        try:
            released.append((semver(tag.removeprefix("v")), tag))
        except ValueError:
            continue
    if released and proposed <= max(released)[0]:
        raise ValueError(f"{version} must be greater than latest release {max(released)[1]}")


def core_floor(path):
    manifest = json.loads(Path(path).read_text())
    floor = manifest.get("requires_core") if isinstance(manifest, dict) else None
    try:
        semver(floor)
    except ValueError as error:
        raise ValueError(f"{path}: requires_core must be a verified MAJOR.MINOR.PATCH string") from error
    return floor


def check_stores(path):
    """`ck upgrade` copies only the databases named here before it replaces the
    program, so a release that leaves one out can't be undone after a migration.
    A test in astrocyte-core ties the number to the newest migration."""
    manifest = json.loads(Path(path).read_text())
    stores = manifest.get("stores") if isinstance(manifest, dict) else None
    version = stores.get("store.db") if isinstance(stores, dict) else None
    if type(version) is not int or version < 1:
        raise ValueError(f"{path}: stores must name store.db with its schema version")


def crate_updates(version):
    semver(version)
    paths = [Path(f"crates/{name}/Cargo.toml") for name in CRATES]
    replacements = []
    for path in paths:
        text = path.read_text()
        old = tomllib.loads(text)["package"]["version"]
        semver(old)
        if semver(version) <= semver(old):
            raise ValueError(f"{path}: requested version must exceed {old}")
        updated, count = re.subn(
            r'(?m)^version = "' + re.escape(old) + r'"$', f'version = "{version}"', text
        )
        if count != 1:
            raise ValueError(f"{path}: expected one explicit package version")
        replacements.append((path, updated))
    return replacements


def crates_at(version):
    """Whether every crate already has this version, as before the first release."""
    found = {
        tomllib.loads(Path(f"crates/{name}/Cargo.toml").read_text())["package"]["version"]
        for name in CRATES
    }
    return found == {version}


def bump(version):
    for path, updated in crate_updates(version):
        path.write_text(updated)


def check_lock(before, after, version):
    old = tomllib.loads(Path(before).read_text())
    new = tomllib.loads(Path(after).read_text())
    for lock in (old, new):
        for name in CRATES:
            packages = [p for p in lock["package"] if p["name"] == name and "source" not in p]
            if len(packages) != 1:
                raise ValueError(f"expected one workspace {name} in Cargo.lock")
            if lock is new and packages[0]["version"] != version:
                raise ValueError(f"Cargo.lock {name} does not match {version}")
            packages[0]["version"] = "WORKSPACE"
    if old != new:
        raise ValueError("Cargo.lock refresh changed more than the workspace versions")


def check_inventory(names):
    actual = set(names)
    if actual != ASSETS or len(names) != len(ASSETS):
        raise ValueError(
            f"asset inventory mismatch: missing {sorted(ASSETS - actual)}, "
            f"unexpected {sorted(actual - ASSETS)} or duplicate names"
        )


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check_sidecar(path):
    sidecar = path.with_name(f"{path.name}.sha256").read_text().strip()
    match = re.fullmatch(r"([a-fA-F0-9]{64}) [ *](.+)", sidecar)
    if not match or match[2] != path.name:
        raise ValueError(f"{path.name}.sha256 must name {path.name}")
    if digest(path) != match[1].lower():
        raise ValueError(f"{path.name}: checksum mismatch")


def check_app(name, bundle, binary, notices):
    """The macOS ZIP holds one app. The job that made it has checked its
    signature and every file; here only the right thing must have arrived."""
    sizes = {member.filename: member.file_size for member in bundle.infolist()}
    needed = (f"{APP}/Contents/MacOS/{binary}", f"{APP}/Contents/Resources/{notices}")
    if any(not member.startswith(f"{APP}/") for member in sizes) or any(
        sizes.get(member, 0) == 0 for member in needed
    ):
        raise ValueError(f"{name} must contain only {APP} with a nonempty {binary} and {notices}")


def check_assets(directory):
    directory = Path(directory)
    check_inventory([path.name for path in directory.iterdir()])
    core_floor(directory / "release-manifest.json")
    check_stores(directory / "release-manifest.json")
    check_sidecar(directory / PAGE)
    check_sidecar(directory / CAUSES)
    for name in sorted(ARCHIVES):
        archive = directory / name
        check_sidecar(archive)
        binary = "ck-astrocyte.exe" if "-windows-" in name else "ck-astrocyte"
        notices = "THIRD-PARTY-NOTICES.md"
        with zipfile.ZipFile(archive) as bundle:
            if "-darwin-" in name:
                check_app(name, bundle, binary, notices)
            elif sorted(bundle.namelist()) != sorted([binary, notices]) or any(
                bundle.getinfo(member).file_size == 0 for member in (binary, notices)
            ):
                raise ValueError(f"{name} must contain only the nonempty root files {binary} and {notices}")
            if bundle.testzip() is not None:
                raise ValueError(f"{name}: ZIP member checksum mismatch")
    print(f"release: checked all {len(ARCHIVES)} ZIPs, the docs page, causes, sidecars and release-manifest.json")


def check_tested_assets(directory, checkout, commit):
    """Check that the files of an earlier run are this commit's release."""
    directory, checkout = Path(directory), Path(checkout)
    check_assets(directory)
    for name, source in (
        ("release-manifest.json", "release-manifest.json"),
        (PAGE, "docs/module/astrocyte.md"),
        (CAUSES, CAUSES_SOURCE),
    ):
        if (directory / name).read_bytes() != (checkout / source).read_bytes():
            raise ValueError(f"{name} differs from {source} at {commit}")
    for name in sorted(ARCHIVES):
        with zipfile.ZipFile(directory / name) as bundle:
            if "-darwin-" in name and TICKET not in bundle.namelist():
                raise ValueError(f"{name}: the app has no ticket from Apple, so macOS would refuse it")
            programs = [member for member in bundle.namelist() if member.endswith(("/ck-astrocyte", ".exe")) or member == "ck-astrocyte"]
            if len(programs) != 1 or commit.encode() not in bundle.read(programs[0]):
                raise ValueError(f"{name}: the program wasn't built from {commit}")
    print(f"release: these are the packages of {commit}")


def github(path):
    return json.loads(subprocess.check_output(["gh", "api", path], text=True))


def github_pages(path):
    """Every page of a list."""
    return json.loads(subprocess.check_output(["gh", "api", "--paginate", "--slurp", path], text=True))


def tested_run(repo, commit):
    """The id of the run that made this commit's packages.

    With two sets of packages nobody could tell which of them was tested, so
    that stops the release. A run that is started over makes a second set, too.
    """
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"expected a full commit, got {commit!r}")
    pages = github_pages(f"repos/{repo}/actions/artifacts?name=release-assets&per_page=100")
    artifacts = [artifact for page in pages for artifact in page["artifacts"]]
    made = []
    for artifact in artifacts:
        if artifact["expired"] or artifact["workflow_run"]["head_sha"] != commit:
            continue
        run = github(f"repos/{repo}/actions/runs/{artifact['workflow_run']['id']}")
        source = (run["event"], run["conclusion"], run["path"].partition("@")[0], run["head_repository"]["full_name"])
        if source == ("workflow_dispatch", "success", WORKFLOW, repo):
            made.append(run["id"])
    if not made:
        raise ValueError(f"no finished run made packages from {commit}; start the release workflow by hand and test them first")
    if len(made) > 1:
        raise ValueError(f"there are {len(made)} sets of packages from {commit} (runs {sorted(made)}); delete those that weren't tested")
    return made[0]


def releases_for(repo, tag):
    # The by-tag release API is for published releases. With contents write
    # permission, the list endpoint also includes drafts.
    pages = github_pages(f"repos/{repo}/releases?per_page=100")
    return [release for page in pages for release in page if release["tag_name"] == tag]


def check_new_draft(repo, tag):
    if releases_for(repo, tag):
        raise ValueError(f"{tag} already has a GitHub release or draft; inspect it before retrying")


def verify_release(state, repo, tag, directory=None):
    if state not in ("draft", "published"):
        raise ValueError(f"unknown release state {state}")
    releases = releases_for(repo, tag)
    if len(releases) != 1 or releases[0]["draft"] != (state == "draft"):
        raise ValueError(f"expected exactly one {state} release for {tag}")
    release = releases[0]
    assets = release["assets"]
    check_inventory([asset["name"] for asset in assets])
    for asset in assets:
        name = asset["name"]
        if asset["state"] != "uploaded" or asset["size"] <= 0:
            raise ValueError(f"{name}: uploaded asset is incomplete")
        if directory is not None:
            path = Path(directory) / name
            # A draft's download addresses are not public. Read the asset back
            # by id, with the token that uploaded it.
            with subprocess.Popen(
                ["gh", "api", "-H", "Accept: application/octet-stream",
                 f"repos/{repo}/releases/assets/{asset['id']}"], stdout=subprocess.PIPE
            ) as download:
                uploaded = hashlib.file_digest(download.stdout, "sha256").hexdigest()
                if download.wait() != 0 or uploaded != digest(path):
                    raise ValueError(f"{name}: uploaded bytes do not match verified local asset")
    print(f"release: the {state} release has all {len(assets)} assets: {release['html_url']}")


def publication_status(repo, tag):
    releases = releases_for(repo, tag)
    if not releases:
        print(f"GitHub release or draft for {tag}: absent")
    for release in releases:
        state = "draft" if release["draft"] else "published"
        print(f"GitHub {state}: {release['html_url']}")
        for asset in release["assets"]:
            print(f"  {asset['name']}: {asset['state']}")


def main():
    command, *args = sys.argv[1:]
    if command == "check-version":
        check_version(args[0], sys.stdin.read())
    elif command == "tag":
        if not args[0].startswith("v"):
            raise ValueError("tag must be vMAJOR.MINOR.PATCH")
        semver(args[0][1:])
    elif command == "floor":
        floor = core_floor(args[0])
        check_stores(args[0])
        print(floor)
    elif command == "assets":
        check_assets(*args)
    elif command == "check-new-draft":
        check_new_draft(*args)
    elif command == "verify-release":
        verify_release(*args)
    elif command == "tested-run":
        print(tested_run(*args))
    elif command == "tested-assets":
        check_tested_assets(*args)
    elif command == "bump":
        bump(*args)
    elif command == "check-crates":
        crate_updates(*args)
    elif command == "crates-at":
        print("yes" if crates_at(*args) else "no")
    elif command == "check-lock":
        check_lock(*args)
    elif command == "publication":
        publication_status(*args)
    else:
        raise ValueError(f"unknown command {command}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError, zipfile.BadZipFile) as error:
        print(f"release: {error}", file=sys.stderr)
        sys.exit(2)
