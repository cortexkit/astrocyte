#!/usr/bin/env python3
"""Checks for the names that replace build folders in a released program."""

import json
from pathlib import Path
import tempfile
import unittest

import release_paths


def flags(text):
    header, value = text.splitlines()
    assert header == "[target.some-target]"
    return json.loads(value.removeprefix("rustflags = "))


class ReleasePaths(unittest.TestCase):
    def test_config_renames_the_checkout_and_cargo_home(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve() / "checkout"
            # Cargo's folder can lie inside the checkout and may not exist yet.
            home = root / "cargo-home"
            renames = release_paths.folders(root, "/toolchain", {"CARGO_HOME": str(home)})
            written = flags(release_paths.config("some-target", renames))
        self.assertIn(f"--remap-path-prefix={root}=/astrocyte".replace("\\", "/"), written)
        self.assertTrue(any(flag.endswith("toolchain=/rust") for flag in written), written)
        self.assertEqual(written[-1], f"--remap-path-prefix={home}=/cargo".replace("\\", "/"))

    def test_windows_folders_are_found_with_either_separator(self):
        renames = {r"D:\builder\.cargo": "/cargo", "D:/builder/.cargo": "/cargo"}
        for text in (rb"x D:\builder\.cargo\registry", b"x d:/builder/.cargo/registry"):
            with self.subTest(text=text):
                self.assertEqual(len(release_paths.remaining(text, renames)), 1)
        self.assertEqual(release_paths.remaining(b"/cargo/registry /astrocyte/crates", renames), [])

    def test_backslashes_survive_the_configuration(self):
        text = release_paths.config("some-target", {r"D:\builder\.cargo": "/cargo"})
        self.assertEqual(flags(text), [r"--remap-path-prefix=D:\builder\.cargo=/cargo"])


if __name__ == "__main__":
    unittest.main()
