#!/usr/bin/env python3
"""Fails unless the declared rust-version covers every locked dependency."""

import json
import pathlib
import subprocess
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[2]


def parse(version):
    parts = [int(part) for part in version.split(".")]
    return tuple(parts + [0] * (3 - len(parts)))


def main():
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text())
    declared = manifest["workspace"]["package"]["rust-version"]
    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--format-version", "1", "--locked", "--all-features"],
            cwd=ROOT,
        )
    )
    members = set(metadata["workspace_members"])
    needed = [
        (parse(p["rust_version"]), p["rust_version"], f"{p['name']} {p['version']}")
        for p in metadata["packages"]
        if p["id"] not in members and p["rust_version"]
    ]
    floor, floor_text, culprit = max(needed)
    if parse(declared) < floor:
        sys.exit(f"rust-version {declared} is too low: {culprit} needs {floor_text}")
    if f'`rust-version = "{declared}"`' not in (ROOT / "CONTRIBUTING.md").read_text():
        sys.exit(f"CONTRIBUTING.md does not state rust-version {declared}")
    print(f"rust-version {declared} covers the lockfile (highest: {culprit}, {floor_text})")


if __name__ == "__main__":
    main()
