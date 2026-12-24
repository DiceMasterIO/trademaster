#!/usr/bin/env python3
"""Fails unless every wheel and sdist in a directory ships the LICENSE."""

import pathlib
import sys
import tarfile
import zipfile


def main():
    directory = pathlib.Path(sys.argv[1])
    archives = sorted(directory.glob("*.whl")) + sorted(directory.glob("*.tar.gz"))
    if not archives:
        sys.exit(f"no wheel or sdist in {directory}")
    for archive in archives:
        if archive.suffix == ".whl":
            with zipfile.ZipFile(archive) as wheel:
                names = wheel.namelist()
                metadata = next(n for n in names if n.endswith(".dist-info/METADATA"))
                described = b"Description-Content-Type: text/markdown" in wheel.read(metadata)
        else:
            with tarfile.open(archive) as sdist:
                names = sdist.getnames()
            described = any(n.endswith("/README.md") for n in names)
        if not any(pathlib.PurePosixPath(n).name == "LICENSE" for n in names):
            sys.exit(f"{archive.name} lacks LICENSE")
        if not described:
            sys.exit(f"{archive.name} lacks the README")
        print(f"{archive.name} ships LICENSE and README")


if __name__ == "__main__":
    main()
