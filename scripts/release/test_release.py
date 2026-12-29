#!/usr/bin/env python3
"""Offline release checks; no GitHub queries, tag writes or Cargo builds."""

import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import release
import release_ci


ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts/release/release.py"


class ReleaseChecks(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "target/scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        temp = tempfile.TemporaryDirectory(dir=scratch)
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)

    def test_release_candidate_without_core_floor_is_refused(self):
        # Mirror only the release driver and manifest check. No Git repository
        # or credentials are needed to refuse this release candidate.
        helper = self.directory / "scripts/release/release.py"
        helper.parent.mkdir(parents=True)
        shutil.copyfile(HELPER, helper)
        driver = self.directory / "scripts/release.sh"
        shutil.copyfile(ROOT / "scripts/release.sh", driver)
        manifest = self.directory / "release-manifest.json"
        manifest.write_text("{}\n")
        result = subprocess.run(
            ["bash", driver, "1.0.0", "--dry-run"], capture_output=True, text=True, timeout=10
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("requires_core must be a verified MAJOR.MINOR.PATCH", result.stderr)
        self.assertIn("no release tag or GitHub draft was created", result.stderr)
        self.assertFalse((self.directory / "target").exists())

    def test_first_release_tags_the_version_that_the_crates_already_have(self):
        with patch.object(release.Path, "read_text", lambda path: '[package]\nversion = "0.1.0"\n'):
            self.assertTrue(release.crates_at("0.1.0"))
            self.assertFalse(release.crates_at("0.1.1"))
            with self.assertRaisesRegex(ValueError, "must exceed 0.1.0"):
                release.crate_updates("0.1.0")
        # The driver takes the first version from the workflow.
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        self.assertRegex(workflow, r"(?m)^  FIRST_VERSION: 0\.1\.0$")

    def test_a_tag_never_builds_and_a_build_never_publishes(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        jobs = dict(re.findall(r"(?ms)^  ([a-z-]+):\n    name: .*?\n(.*?)(?=^  [a-z-]+:\n    name: |\Z)", workflow))
        self.assertEqual(sorted(jobs), ["assets", "build", "gate", "publish", "start-intel", "verify"])
        condition = {name: re.search(r"(?m)^    if: (.*)$", body)[1] for name, body in jobs.items()}
        self.assertIn("github.event_name == 'workflow_dispatch' && !inputs.rehearse_publishing", condition["build"])
        self.assertIn("needs.build.result == 'success'", condition["assets"])
        # The Intel app is built on Apple silicon, so it counts only after a start on an Intel Mac.
        self.assertIn("needs.start-intel.result == 'success'", condition["assets"])
        self.assertIn("    runs-on: macos-15-intel\n", jobs["start-intel"])
        # A run that builds skips the gate, and publishing needs it.
        self.assertEqual(condition["gate"], "github.event_name == 'push' || inputs.rehearse_publishing")
        self.assertIn("needs.gate.result == 'success'", condition["publish"])
        self.assertEqual(workflow.count("contents: write"), 1)
        self.assertIn("contents: write", jobs["publish"])

    def test_build_compares_each_programs_causes_to_the_file_being_published(self):
        workflow = (ROOT / ".github/workflows/release.yml").read_text()
        build = workflow.split("\n  build:\n", 1)[1].split("\n  assets:\n", 1)[0]
        self.assertIn(
            '"$bin" --causes > target/causes-astrocyte.json\n'
            f'          cmp {release.CAUSES_SOURCE} target/causes-astrocyte.json',
            build,
        )
        assets = workflow.split("\n  assets:\n", 1)[1].split("\n  publish:\n", 1)[0]
        self.assertIn(f"cp astrocyte/{release.CAUSES_SOURCE} assets/", assets)
        self.assertIn(f"sha256sum {release.CAUSES} > {release.CAUSES}.sha256", assets)

    def test_manifest_floor_checks_type_and_format(self):
        manifest = self.directory / "release-manifest.json"
        for invalid in ("null", "21", '"v0.21.3"', '"01.21.3"', '"0.21.3-alpha"'):
            with self.subTest(invalid=invalid):
                manifest.write_text('{"requires_core":' + invalid + '}')
                with self.assertRaisesRegex(ValueError, "requires_core must be"):
                    release.core_floor(manifest)
        manifest.write_text('{"requires_core":"0.21.3"}')
        self.assertEqual(release.core_floor(manifest), "0.21.3")

    def test_manifest_names_the_database_and_its_schema_version(self):
        manifest = self.directory / "release-manifest.json"
        for invalid in ("null", "{}", '{"other.db":3}', '{"store.db":"3"}', '{"store.db":0}', '{"store.db":true}'):
            with self.subTest(invalid=invalid):
                manifest.write_text('{"requires_core":"0.21.3","stores":' + invalid + '}')
                result = subprocess.run(
                    [sys.executable, HELPER, "floor", manifest], capture_output=True, text=True, timeout=10
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("stores must name store.db", result.stderr)
        release.check_stores(ROOT / "release-manifest.json")

    def test_tag_requires_v_prefix_and_plain_version(self):
        for tag, expected in (("v0.1.0", 0), ("0.1.0", 2), ("vv0.1.0", 2), ("v0.1.0-rc.1", 2)):
            with self.subTest(tag=tag):
                result = subprocess.run([sys.executable, HELPER, "tag", tag], capture_output=True, timeout=10)
                self.assertEqual(result.returncode, expected)

    def write_archive(self, target, *members):
        archive = self.directory / f"ck-astrocyte-{target}.zip"
        with zipfile.ZipFile(archive, "w") as bundle:
            for member in members:
                name, contents = member if isinstance(member, tuple) else (member, "fixture")
                bundle.writestr(name, contents)
        checksum = hashlib.sha256(archive.read_bytes()).hexdigest()
        archive.with_suffix(".zip.sha256").write_text(f"{checksum}  {archive.name}\n")
        return archive

    def write_programs(self, commit, macos_ticket=True):
        """Packages as the workflow makes them, with the commit in each program."""
        program = b"program built from " + commit.encode()
        notices = "THIRD-PARTY-NOTICES.md"
        self.write_inventory()
        for target in ("linux-x64", "linux-arm64"):
            self.write_archive(target, ("ck-astrocyte", program), notices)
        for target in ("windows-x64", "windows-arm64"):
            self.write_archive(target, ("ck-astrocyte.exe", program), notices)
        info, binary, app_notices = self.app_files()
        ticket = ["Spending Tracker.app/Contents/CodeResources"] if macos_ticket else []
        for target in ("darwin-arm64", "darwin-x64"):
            self.write_archive(target, info, (binary, program), app_notices, *ticket)

    def app_files(self):
        contents = "Spending Tracker.app/Contents"
        return [
            f"{contents}/Info.plist",
            f"{contents}/MacOS/ck-astrocyte",
            f"{contents}/Resources/THIRD-PARTY-NOTICES.md",
        ]

    def write_inventory(self):
        for target in release.TARGETS:
            binary = "ck-astrocyte.exe" if target.startswith("windows") else "ck-astrocyte"
            if target.startswith("darwin"):
                self.write_archive(target, *self.app_files())
            else:
                self.write_archive(target, binary, "THIRD-PARTY-NOTICES.md")
        (self.directory / "release-manifest.json").write_text(
            '{"requires_core":"0.21.3","stores":{"store.db":3}}'
        )
        page = self.directory / "module-astrocyte.md"
        page.write_text("# Spending Tracker\n")
        checksum = hashlib.sha256(page.read_bytes()).hexdigest()
        (self.directory / "module-astrocyte.md.sha256").write_text(f"{checksum}  {page.name}\n")
        causes = self.directory / "causes-astrocyte.json"
        causes.write_bytes(b'{"schema":"cortexkit.causes/v1","owner":"astrocyte","causes":[]}\n')
        checksum = hashlib.sha256(causes.read_bytes()).hexdigest()
        (self.directory / "causes-astrocyte.json.sha256").write_text(f"{checksum}  {causes.name}\n")

    def test_release_requires_checked_causes(self):
        self.write_inventory()
        causes = self.directory / "causes-astrocyte.json"
        causes.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "causes-astrocyte.json: checksum mismatch"):
            release.check_assets(self.directory)
        causes.unlink()
        with self.assertRaisesRegex(ValueError, "missing.*causes-astrocyte.json"):
            release.check_assets(self.directory)

    def test_docs_page_is_released_with_its_checksum(self):
        self.write_inventory()
        page = self.directory / "module-astrocyte.md"
        page.write_text("# Another page\n")
        with self.assertRaisesRegex(ValueError, "module-astrocyte.md: checksum mismatch"):
            release.check_assets(self.directory)
        page.unlink()
        with self.assertRaisesRegex(ValueError, "missing.*module-astrocyte.md"):
            release.check_assets(self.directory)

    def test_exact_inventory_sidecars_and_root_executable(self):
        self.write_inventory()
        release.check_assets(self.directory)

        archive = self.directory / "ck-astrocyte-windows-arm64.zip"
        archive.unlink()
        with self.assertRaisesRegex(ValueError, "missing.*windows-arm64.zip"):
            release.check_assets(self.directory)

        self.write_archive("windows-arm64", "ck-astrocyte.exe", "THIRD-PARTY-NOTICES.md", "spend_drive.exe")
        with self.assertRaisesRegex(ValueError, "only the nonempty root files"):
            release.check_assets(self.directory)

        self.write_archive("windows-arm64", "ck-astrocyte.exe", "THIRD-PARTY-NOTICES.md")
        archive.write_bytes(archive.read_bytes() + b"tampered")
        with self.assertRaisesRegex(ValueError, "windows-arm64.zip: checksum mismatch"):
            release.check_assets(self.directory)

    def test_notices_must_be_nonempty_and_at_zip_root(self):
        self.write_inventory()
        binary = "ck-astrocyte"
        notices = "THIRD-PARTY-NOTICES.md"
        self.write_archive("linux-arm64", notices, binary)
        release.check_assets(self.directory)

        for members in ((binary,), (binary, f"docs/{notices}"), (binary, (notices, ""))):
            with self.subTest(members=members):
                self.write_archive("linux-arm64", *members)
                with self.assertRaisesRegex(ValueError, f"only the nonempty root files.*{notices}"):
                    release.check_assets(self.directory)

    def test_macos_zip_holds_only_the_app_with_program_and_notices(self):
        self.write_inventory()
        info, program, notices = self.app_files()
        for members in (
            ("ck-astrocyte", "THIRD-PARTY-NOTICES.md"),
            (info, program),
            (info, (program, ""), notices),
            (info, program, notices, "ck-astrocyte"),
            (info, program.replace("Spending Tracker", "ck-astrocyte"), notices),
        ):
            with self.subTest(members=members):
                self.write_archive("darwin-arm64", *members)
                with self.assertRaisesRegex(ValueError, "must contain only Spending Tracker.app"):
                    release.check_assets(self.directory)

    def test_tag_publishes_only_this_commits_packages(self):
        commit = "a1" * 20
        checkout = self.directory / "checkout"
        self.directory = self.directory / "assets"
        self.directory.mkdir()
        (checkout / "docs/module").mkdir(parents=True)
        self.write_programs(commit)
        shutil.copyfile(self.directory / "release-manifest.json", checkout / "release-manifest.json")
        shutil.copyfile(self.directory / "module-astrocyte.md", checkout / "docs/module/astrocyte.md")
        (checkout / release.CAUSES_SOURCE).parent.mkdir(parents=True)
        shutil.copyfile(self.directory / release.CAUSES, checkout / release.CAUSES_SOURCE)
        release.check_tested_assets(self.directory, checkout, commit)

        with self.assertRaisesRegex(ValueError, "wasn't built from b2b2"):
            release.check_tested_assets(self.directory, checkout, "b2" * 20)
        self.write_archive("windows-x64", "ck-astrocyte.exe", "THIRD-PARTY-NOTICES.md")
        with self.assertRaisesRegex(ValueError, "windows-x64.zip: the program wasn't built from a1a1"):
            release.check_tested_assets(self.directory, checkout, commit)
        self.write_programs(commit, macos_ticket=False)
        with self.assertRaisesRegex(ValueError, "no ticket from Apple"):
            release.check_tested_assets(self.directory, checkout, commit)
        self.write_programs(commit)
        for name in ("release-manifest.json", "docs/module/astrocyte.md", release.CAUSES_SOURCE):
            with self.subTest(name=name):
                original = (checkout / name).read_bytes()
                (checkout / name).write_bytes(original + b" ")
                with self.assertRaisesRegex(ValueError, f"differs from {name}"):
                    release.check_tested_assets(self.directory, checkout, commit)
                (checkout / name).write_bytes(original)

    def test_tag_takes_the_one_set_of_packages_that_was_made_by_hand(self):
        commit = "a1" * 20

        def tested_run(*artifacts, page_size=100, **changes):
            def gh(args, *, text):
                self.assertTrue(text)
                self.assertEqual(args[:2], ["gh", "api"])
                path = args[-1]
                if "/artifacts?" in path:
                    pages = [
                        dict(artifacts=[
                            dict(expired=expired, workflow_run=dict(id=run, head_sha=sha))
                            for run, sha, expired in artifacts[start:start + page_size]
                        ])
                        for start in range(0, len(artifacts), page_size)
                    ]
                    # Without these, gh prints the first page only.
                    all_pages = args[2:-1] == ["--paginate", "--slurp"]
                    return json.dumps(pages if all_pages else pages[0])
                run = int(path.rsplit("/", 1)[1])
                return json.dumps(dict(
                    id=run, event="workflow_dispatch", conclusion="success",
                    path=".github/workflows/release.yml@refs/heads/master",
                    head_repository=dict(full_name="owner/repo")) | changes)

            with patch.object(release.subprocess, "check_output", side_effect=gh):
                return release.tested_run("owner/repo", commit)

        other = "b2" * 20
        self.assertEqual(tested_run((7, commit, False), (8, other, False), (6, commit, True)), 7)
        for artifacts, changes in (
            ([(8, other, False)], {}),
            ([(7, commit, True)], {}),
            ([(7, commit, False)], dict(event="push")),
            ([(7, commit, False)], dict(conclusion="failure")),
            ([(7, commit, False)], dict(path=".github/workflows/other.yml")),
            ([(7, commit, False)], dict(head_repository=dict(full_name="fork/repo"))),
        ):
            with self.subTest(artifacts=artifacts, changes=changes):
                with self.assertRaisesRegex(ValueError, "no finished run made packages"):
                    tested_run(*artifacts, **changes)
        # Two runs, or one run that was started over.
        for second in (9, 7):
            with self.subTest(second=second), self.assertRaisesRegex(ValueError, "2 sets of packages"):
                tested_run((7, commit, False), (second, commit, False))
        # The second set is only on the list's next page.
        with self.assertRaisesRegex(ValueError, "2 sets of packages"):
            tested_run((7, commit, False), (8, other, False), (9, commit, False), page_size=2)
        self.assertEqual(tested_run((8, other, False), (7, commit, False), page_size=1), 7)
        with self.assertRaisesRegex(ValueError, "full commit"):
            release.tested_run("owner/repo", commit[:12])

    def test_uploaded_release_is_complete_and_matches_local_bytes(self):
        self.write_inventory()
        paths = sorted(self.directory.iterdir())
        assets = [dict(id=i, name=p.name, state="uploaded", size=p.stat().st_size) for i, p in enumerate(paths)]
        draft = dict(draft=True, assets=assets, html_url="https://example.invalid/draft")
        wrong_asset = None

        def download(args, *, stdout):
            self.assertEqual(stdout, subprocess.PIPE)
            self.assertEqual(args[:4], ["gh", "api", "-H", "Accept: application/octet-stream"])
            path = paths[int(args[4].rsplit("/", 1)[1])]
            contents = path.read_bytes() if path.name != wrong_asset else b"different uploaded bytes"
            return FakeDownload(contents)

        with patch.object(release, "releases_for", return_value=[draft]), patch.object(
            release.subprocess, "Popen", side_effect=download
        ) as requests:
            release.verify_release("draft", "owner/repo", "v0.1.0", self.directory)
            self.assertEqual(len(paths), 17)
            self.assertCountEqual(
                [int(call.args[0][-1].rsplit("/", 1)[1]) for call in requests.call_args_list],
                range(len(paths)),
            )
            with self.assertRaisesRegex(ValueError, "already has a GitHub release or draft"):
                release.check_new_draft("owner/repo", "v0.1.0")
            wrong_asset = "ck-astrocyte-windows-x64.zip.sha256"
            with self.assertRaisesRegex(ValueError, "uploaded bytes do not match"):
                release.verify_release("draft", "owner/repo", "v0.1.0", self.directory)
            draft["draft"] = False
            with self.assertRaisesRegex(ValueError, "expected exactly one draft release"):
                release.verify_release("draft", "owner/repo", "v0.1.0", self.directory)
            wrong_asset = None
            release.verify_release("published", "owner/repo", "v0.1.0", self.directory)
            draft["draft"] = True
            with self.assertRaisesRegex(ValueError, "expected exactly one published release"):
                release.verify_release("published", "owner/repo", "v0.1.0", self.directory)


class FakeDownload:
    def __init__(self, contents):
        self.stdout = io.BytesIO(contents)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stdout.close()

    def wait(self):
        return 0


class ReleaseCIChecks(unittest.TestCase):
    def test_only_exact_push_ci_with_every_required_check_qualifies(self):
        run = dict(headSha="candidate", headBranch="train/release-0.1.0", event="push",
                   status="completed", conclusion="success")
        self.assertTrue(release_ci.eligible(run, "candidate"))
        self.assertFalse(release_ci.eligible(run, "previous"))
        self.assertFalse(release_ci.eligible({**run, "event": "schedule"}, "candidate"))
        self.assertFalse(release_ci.eligible({**run, "headBranch": "feature"}, "candidate"))

        listed = (ROOT / "scripts/release/required-checks.txt").read_text()
        required = release_ci.required_checks({"contexts": ["extra-protected-check"]}, listed)
        self.assertEqual(required, {"Test (ubuntu)", "Test (windows)", "Test (macOS)", "Test (Intel Mac)", "extra-protected-check"})
        jobs = [dict(name=name, status="completed", conclusion="success") for name in required]
        self.assertEqual(release_ci.missing_checks(jobs, required), [])
        windows = next(job for job in jobs if job["name"] == "Test (windows)")
        windows["conclusion"] = "skipped"
        self.assertEqual(release_ci.missing_checks(jobs, required), [
            "Test (windows): not every matching job completed successfully"
        ])


if __name__ == "__main__":
    unittest.main()
