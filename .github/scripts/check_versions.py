#!/usr/bin/env python3
"""Fails unless every published manifest carries the same version.

With a tag argument (`v1.2.3`), the tag must match that version too, and
CHANGELOG.md must have it as its newest release with nothing left Unreleased.
"""

import json
import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[2]


def check_changelog(version):
    text = (ROOT / "CHANGELOG.md").read_text()
    # [preamble, name, body, name, body, ...]
    parts = re.split(r"^## \[([^\]]+)\].*$", text, flags=re.MULTILINE)
    sections = list(zip(parts[1::2], parts[2::2]))
    if any(name == "Unreleased" and body.strip() for name, body in sections):
        sys.exit("CHANGELOG.md still lists changes under Unreleased")
    newest = next((name for name, _ in sections if name != "Unreleased"), None)
    if newest != version:
        sys.exit(f"CHANGELOG.md newest version heading is {newest}, not {version}")


def main():
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    version = cargo["package"]["version"]
    package = json.loads((ROOT / "crates/trademaster-js/package.json").read_text())
    pyproject = tomllib.loads((ROOT / "crates/trademaster-py/pyproject.toml").read_text())

    found = {
        "package.json": package["version"],
        "pyproject.toml": pyproject["project"]["version"],
    }
    for name, dependency in cargo["dependencies"].items():
        if name.startswith("trademaster-"):
            found[f"Cargo.toml dependency {name}"] = dependency["version"]
    for name, pinned in package["optionalDependencies"].items():
        found[f"package.json optionalDependency {name}"] = pinned
    if len(sys.argv) > 1:
        tag = sys.argv[1]
        found[f"tag {tag}"] = tag.removeprefix("v") if tag.startswith("v") else "(no v prefix)"

    wrong = [f"{where}: {value}" for where, value in found.items() if value != version]
    if wrong:
        sys.exit(f"workspace version is {version}, but:\n  " + "\n  ".join(wrong))
    if len(sys.argv) > 1:
        check_changelog(version)
    print(f"all versions are {version}")


if __name__ == "__main__":
    main()
