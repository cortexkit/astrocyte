#!/usr/bin/env python3
"""Reject a Windows release binary that imports the Visual C++ runtime."""

from pathlib import Path
import re
import struct
import sys


VC_RUNTIME = re.compile(
    r"(?:vcruntime.*|msvcp.*|msvcr[0-9]+|concrt.*|vcomp.*|vccorlib.*|ucrtbased)\.dll",
    re.IGNORECASE | re.ASCII,
)


class PEImage:
    def __init__(self, data):
        self.data = data
        if data[:2] != b"MZ" or len(data) < 64:
            raise ValueError("missing DOS header")
        pe_offset, = struct.unpack_from("<I", data, 0x3C)
        if data[pe_offset:pe_offset + 4] != b"PE\0\0":
            raise ValueError("missing PE signature")

        coff = pe_offset + 4
        section_count, = struct.unpack_from("<H", data, coff + 2)
        optional_size, = struct.unpack_from("<H", data, coff + 16)
        optional = coff + 20
        sections = optional + optional_size
        if sections + 40 * section_count > len(data):
            raise ValueError("truncated PE headers")
        magic, = struct.unpack_from("<H", data, optional)
        if magic == 0x10B:  # PE32
            directory_start, base_offset, base_type = 96, 28, "<I"
        elif magic == 0x20B:  # PE32+
            directory_start, base_offset, base_type = 112, 24, "<Q"
        else:
            raise ValueError("unsupported PE optional header")
        if optional_size < directory_start:
            raise ValueError("truncated PE optional header")
        self.image_base, = struct.unpack_from(base_type, data, optional + base_offset)
        self.header_size, = struct.unpack_from("<I", data, optional + 60)
        if not sections + 40 * section_count <= self.header_size <= len(data):
            raise ValueError("invalid PE header size")
        directory_count, = struct.unpack_from("<I", data, optional + directory_start - 4)
        if directory_start + 8 * directory_count > optional_size:
            raise ValueError("truncated PE data directories")
        self.directories = list(struct.iter_unpack(
            "<II", data[optional + directory_start:optional + directory_start + 8 * directory_count],
        ))

        self.sections = []
        for offset in range(sections, sections + 40 * section_count, 40):
            _, rva, size, file_offset = struct.unpack_from("<IIII", data, offset + 8)
            if size and file_offset + size > len(data):
                raise ValueError("truncated PE section")
            self.sections.append((rva, size, file_offset))

    def file_span(self, rva):
        """Return the file offset and end of the contiguous file-backed span."""
        if 0 < rva < self.header_size:
            return rva, self.header_size
        for start, size, file_offset in self.sections:
            if start <= rva < start + size:
                return file_offset + rva - start, file_offset + size
        raise ValueError(f"unmapped PE RVA 0x{rva:x}")

    def dll_name(self, rva):
        start, limit = self.file_span(rva)
        end = self.data.find(b"\0", start, limit)
        if end <= start:
            raise ValueError(f"empty or unterminated DLL name at RVA 0x{rva:x}")
        return self.data[start:end].decode("ascii")

    def dlls(self, directory, descriptor, name_field, *, delay=False):
        if directory >= len(self.directories) or self.directories[directory] == (0, 0):
            return
        rva, size = self.directories[directory]
        start, limit = self.file_span(rva)
        end = start + size
        descriptor_size = struct.calcsize(descriptor)
        if not descriptor_size <= size or end > limit:
            raise ValueError(f"invalid PE import directory {directory} bounds")
        for offset in range(start, end - descriptor_size + 1, descriptor_size):
            fields = struct.unpack_from(descriptor, self.data, offset)
            if not any(fields):
                return
            name_rva = fields[name_field]
            if delay:
                attributes = fields[0]
                if attributes == 0:
                    # Legacy delay descriptors store virtual addresses, not RVAs.
                    name_rva -= self.image_base
                elif attributes != 1:
                    raise ValueError("unsupported PE delay-import attributes")
            yield self.dll_name(name_rva)
        raise ValueError(f"unterminated PE import directory {directory}")


def main(binary):
    try:
        pe = PEImage(Path(binary).read_bytes())
        forbidden = []
        for label, dlls in (
            ("import", pe.dlls(1, "<5I", 3)),
            ("delay import", pe.dlls(13, "<8I", 1, delay=True)),
        ):
            for dll in dlls:
                print(f"{binary}: {label}: {dll}")
                basename = dll.replace("\\", "/").rsplit("/", 1)[-1]
                if VC_RUNTIME.fullmatch(basename):
                    forbidden.append(dll)
    except (OSError, ValueError, struct.error) as error:
        print(f"{binary}: cannot check PE imports: {error}", file=sys.stderr)
        return 2
    if forbidden:
        print(f"{binary}: imports the Visual C++ runtime: {', '.join(forbidden)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
