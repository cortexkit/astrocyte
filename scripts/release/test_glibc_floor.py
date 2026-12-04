#!/usr/bin/env python3
"""Exercise the Linux release check without depending on readelf or Linux."""

from contextlib import redirect_stderr, redirect_stdout
import io
import subprocess
import unittest
from unittest.mock import patch

import check_glibc_floor


class GlibcFloorChecks(unittest.TestCase):
    def test_limit_applies_to_version_needs_including_weak_needs(self):
        version_info = """
Version definition section '.gnu.version_d' contains 1 entry:
  0x0000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_2.40

Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_2.9  Flags: none  Version: 3
  0x0020:   Name: GLIBC_2.{minor}  Flags: {flags}  Version: 4
"""
        for minor, flags, expected in ((28, "none", 0), (29, "WEAK", 1)):
            with self.subTest(minor=minor, flags=flags):
                stdout, stderr = io.StringIO(), io.StringIO()
                with patch.object(
                    check_glibc_floor.subprocess,
                    "check_output",
                    return_value=version_info.format(minor=minor, flags=flags),
                ), redirect_stdout(stdout), redirect_stderr(stderr):
                    result = check_glibc_floor.main("ck-astrocyte")
                self.assertEqual(result, expected, stdout.getvalue() + stderr.getvalue())
                report = stderr if expected else stdout
                self.assertIn(f"requires GLIBC_2.{minor} (limit GLIBC_2.28)", report.getvalue())

    def test_readelf_failure_is_refused(self):
        stderr = io.StringIO()
        with patch.object(
            check_glibc_floor.subprocess,
            "check_output",
            side_effect=subprocess.CalledProcessError(1, "readelf"),
        ), redirect_stderr(stderr):
            self.assertEqual(check_glibc_floor.main("ck-astrocyte"), 2)
        self.assertIn("readelf failed", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
