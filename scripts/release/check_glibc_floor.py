#!/usr/bin/env python3
"""Reject a Linux release binary that needs a newer glibc than 2.28."""

import os
import re
import subprocess
import sys


def main(binary):
    try:
        version_info = subprocess.check_output(
            ["readelf", "--wide", "--version-info", "--", binary],
            env=dict(os.environ, LC_ALL="C"),
            text=True,
        )
    except (OSError, subprocess.CalledProcessError) as error:
        print(f"{binary}: readelf failed: {error}", file=sys.stderr)
        return 2

    # readelf lists Name before Flags for requirements, not for definitions.
    # Count requirements regardless of the flag value, including weak ones.
    versions = re.findall(
        r"^\s*0x[0-9a-f]+:\s+Name: GLIBC_([0-9]+(?:\.[0-9]+)+)\s+Flags:",
        version_info,
        re.M,
    )
    if not versions:
        print(f"{binary}: no glibc version requirements found", file=sys.stderr)
        return 2

    required = max(tuple(map(int, version.split("."))) for version in versions)
    version = "GLIBC_" + ".".join(map(str, required))
    exceeds_floor = required > (2, 28)
    print(
        f"{binary}: requires {version} (limit GLIBC_2.28)",
        file=sys.stderr if exceeds_floor else sys.stdout,
    )
    return int(exceeds_floor)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
