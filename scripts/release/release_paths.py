#!/usr/bin/env python3
"""Keep the build computer's folder names out of the released program.

Rust stores source paths in a program for its panic messages. They would name
the folders of the computer that built it, and two builds of one commit in
different folders would differ.

    release_paths.py config <target>    print a Cargo configuration that renames them
    release_paths.py check <program>    refuse a program that still contains one
"""

import json
import os
from pathlib import Path
import subprocess
import sys


def folders(root: Path, sysroot: str, environment: dict[str, str]) -> dict[str, str]:
    """Return each build folder, as given and with links resolved, and its new name.

    The compiler's own folder appears if its library sources are installed there.
    """
    cargo_home = Path(environment.get("CARGO_HOME") or Path.home() / ".cargo")
    found = {}
    for folder, name in ((root, "/astrocyte"), (cargo_home, "/cargo"), (sysroot, "/rust")):
        for path in (os.path.abspath(folder), os.path.realpath(folder)):
            # Compilers on Windows write either separator.
            found[path] = name
            found[path.replace("\\", "/")] = name
    return found


def config(target: str, renames: dict[str, str]) -> str:
    # Cargo joins this list with the target's flags in .cargo/config.toml. The
    # RUSTFLAGS variable would replace those, and Windows needs them. rustc uses
    # the last prefix that matches, so a folder inside another one comes later.
    flags = [f"--remap-path-prefix={folder}={renames[folder]}" for folder in sorted(renames, key=len)]
    return f"[target.{target}]\nrustflags = {json.dumps(flags)}\n"


def remaining(program: bytes, renames: dict[str, str]) -> list[str]:
    """Return the build folders that `program` still contains."""
    lowered = program.lower()
    return [folder for folder in renames if folder.lower().encode() in lowered]


def main() -> int:
    if len(sys.argv) != 3 or sys.argv[1] not in ("config", "check"):
        print(__doc__, file=sys.stderr)
        return 2
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], check=True, capture_output=True, text=True)
    renames = folders(Path(), sysroot.stdout.strip(), dict(os.environ))
    if sys.argv[1] == "config":
        print(config(sys.argv[2], renames), end="")
        return 0
    left = remaining(Path(sys.argv[2]).read_bytes(), renames)
    if left:
        print(f"REFUSING: {sys.argv[2]} contains build folders: {', '.join(left)}", file=sys.stderr)
        return 1
    print("no build folder in the program")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
