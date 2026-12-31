#!/usr/bin/env python3
"""Compare Cargo metadata and Cargo.lock with the workspace's declared Git pins.

With no Git sources declared in Cargo.toml, both metadata and Cargo.lock must be
free of Git dependencies.
"""
import json
import re
import sys
import tomllib
from pathlib import Path

root = Path(__file__).resolve().parent.parent
manifest = tomllib.loads((root / "Cargo.toml").read_text())
declared = {}
sources = {}
errors = []
for name, spec in manifest["workspace"]["dependencies"].items():
    if not isinstance(spec, dict) or "git" not in spec:
        continue
    url = spec["git"]
    rev = spec.get("rev", "")
    if not re.fullmatch("[0-9a-f]{40}", rev) or not spec.get("version"):
        errors.append(f"{name}: expected a full revision and version")
    source = f"git+{url}?rev={rev}#{rev}"
    if sources.setdefault(url, source) != source:
        errors.append(f"{url}: inconsistent workspace revisions")
    declared[name] = source

metadata = json.loads(Path(sys.argv[1]).read_text())["packages"]
locked = tomllib.loads((root / "Cargo.lock").read_text())["package"]
for label, packages in [("metadata", metadata), ("lockfile", locked)]:
    found = set()
    for package in packages:
        name = package["name"]
        source = package.get("source") or ""
        if source.startswith("git+") and source not in sources.values():
            errors.append(f"{label}: {name}: unexpected source {source}")
        if name in declared:
            if declared[name] != source:
                errors.append(f"{label}: {name}: expected {declared[name]}, found {source}")
            found.add(name)
    for name in sorted(declared.keys() - found):
        errors.append(f"{label}: missing {name}")
if errors:
    sys.exit("\n".join(errors))
print("git sources ok:", ", ".join(sorted(declared)) or "none")
