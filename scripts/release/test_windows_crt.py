#!/usr/bin/env python3
"""Exercise the Windows release check with synthetic PE images."""

from contextlib import redirect_stderr, redirect_stdout
import io
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest

import check_windows_crt


def pe_image(imports=(), delayed=(), *, by_address=False):
    data = bytearray(0x600)
    data[:2] = b"MZ"
    struct.pack_into("<I", data, 0x3C, 0x80)
    data[0x80:0x84] = b"PE\0\0"
    # Legacy delay descriptors have 32-bit addresses. Use PE32 for that fixture
    # and PE32+ for the others, like the x64 and ARM64 release binaries.
    optional = 0x98
    directory = optional + (96 if by_address else 112)
    sections = directory + 8 * 16
    struct.pack_into("<HH12xHH", data, 0x84,
                     0x14C if by_address else 0x8664, 1, sections - optional, 2)
    struct.pack_into("<H", data, optional, 0x10B if by_address else 0x20B)
    if by_address:
        struct.pack_into("<I", data, optional + 28, 0x400000)
    else:
        struct.pack_into("<Q", data, optional + 24, 0x140000000)
    struct.pack_into("<I", data, optional + 60, 0x200)
    struct.pack_into("<I", data, directory - 4, 16)
    struct.pack_into("<8s4I", data, sections, b".rdata", 0x400, 0x1000, 0x400, 0x200)

    name_offset = 0x380
    for index, dlls, table_offset, width in (
        (1, imports, 0x220, 20), (13, delayed, 0x2A0, 32),
    ):
        if not dlls:
            continue
        struct.pack_into("<II", data, directory + 8 * index,
                         table_offset + 0xE00, width * (len(dlls) + 1))
        for i, dll in enumerate(dlls):
            name_rva = name_offset + 0xE00
            offset = table_offset + i * width
            if index == 1:
                struct.pack_into("<I", data, offset + 12, name_rva)
            elif by_address:
                struct.pack_into("<II", data, offset, 0, name_rva + 0x400000)
            else:
                struct.pack_into("<II", data, offset, 1, name_rva)
            name = dll.encode("ascii") + b"\0"
            data[name_offset:name_offset + len(name)] = name
            name_offset += len(name)
    return data


class WindowsCrtChecks(unittest.TestCase):
    def run_check(self, contents, expected):
        stdout, stderr = io.StringIO(), io.StringIO()
        with TemporaryDirectory() as directory:
            binary = Path(directory) / "release.exe"
            binary.write_bytes(contents)
            with redirect_stdout(stdout), redirect_stderr(stderr):
                result = check_windows_crt.main(binary)
        self.assertEqual(result, expected, stdout.getvalue() + stderr.getvalue())
        return stdout.getvalue(), stderr.getvalue()

    def test_static_binary_accepts_system_and_ucrt_imports(self):
        stdout, stderr = self.run_check(pe_image(
            imports=("KERNEL32.dll", "api-ms-win-crt-runtime-l1-1-0.dll", "msvcrt.dll"),
            delayed=("ucrtbase.dll",),
        ), 0)
        for dll in ("KERNEL32.dll", "api-ms-win-crt-runtime-l1-1-0.dll", "msvcrt.dll"):
            self.assertIn(f": import: {dll}", stdout)
        self.assertIn(": delay import: ucrtbase.dll", stdout)
        self.assertEqual(stderr, "")

    def test_direct_runtime_import_is_refused(self):
        for dll in ("VCRUNTIME140.dll", "vcruntime140_1.dll", "msvcr120.dll",
                    "concrt140.dll", "vcomp140.dll", "vccorlib140.dll", "ucrtbased.dll"):
            with self.subTest(dll=dll):
                stdout, stderr = self.run_check(pe_image(imports=(dll, "KERNEL32.dll")), 1)
                self.assertIn(f": import: {dll}", stdout)
                self.assertIn(": import: KERNEL32.dll", stdout)
                self.assertIn(f"imports the Visual C++ runtime: {dll}", stderr)

    def test_delay_runtime_import_is_refused(self):
        stdout, stderr = self.run_check(pe_image(delayed=("MSVCP140.dll",)), 1)
        self.assertIn(": delay import: MSVCP140.dll", stdout)
        self.assertIn("imports the Visual C++ runtime: MSVCP140.dll", stderr)

    def test_by_address_delay_runtime_import_is_refused(self):
        stdout, stderr = self.run_check(pe_image(delayed=("MSVCP140.dll",), by_address=True), 1)
        self.assertIn(": delay import: MSVCP140.dll", stdout)
        self.assertIn("imports the Visual C++ runtime: MSVCP140.dll", stderr)

    def test_non_pe_file_is_refused(self):
        _, stderr = self.run_check(b"not a PE file", 2)
        self.assertIn("missing DOS header", stderr)

    def test_unterminated_import_directory_is_refused(self):
        image = pe_image(imports=("KERNEL32.dll",))
        struct.pack_into("<I", image, 0x98 + 112 + 8 + 4, 20)
        _, stderr = self.run_check(image, 2)
        self.assertIn("unterminated PE import directory 1", stderr)


if __name__ == "__main__":
    unittest.main()
