#!/usr/bin/env python3
"""Print the packages whose src/lib.rs declares no_std, one per line.

Matches `#![no_std]` and `#![cfg_attr(..., no_std)]` in workspace member libraries.
"""
import re
import tomllib
from pathlib import Path

root = Path(__file__).resolve().parent.parent
pattern = re.compile(r"^\s*#!\[(?:no_std|cfg_attr\(.*\bno_std\b.*\))\]", re.M)
names = []
workspace = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]
libraries = {
    lib
    for member in workspace["members"]
    for lib in root.glob(f"{member}/src/lib.rs")
}
for lib in sorted(libraries):
    if not lib.is_file():
        continue
    if pattern.search(lib.read_text()):
        manifest = tomllib.loads((lib.parent.parent / "Cargo.toml").read_text())
        names.append(manifest["package"]["name"])
print("\n".join(names))
