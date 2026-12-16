#!/usr/bin/env python3
# SPDX-License-Identifier: MulanPSL-2.0
"""Check direct dependencies on private ChunkServer headers."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "src" / "chunkserver"
RESTRICTED = {
    "runtime": ("pg/", "localstore/", "transport/", "service/"),
    "localstore": ("pg/", "transport/", "service/"),
    "transport": ("pg/", "localstore/", "service/"),
    "pg": ("service/", "transport/tcp/", "transport/rdma/"),
    "service": ("localstore/", "pg/mutable/", "pg/immutable/",
                "transport/tcp/", "transport/rdma/"),
}
INCLUDE = re.compile(r'^\s*#\s*include\s*["<]([^">]+)[">]')
errors = []
for module, forbidden in RESTRICTED.items():
    for source in (ROOT / module).rglob("*"):
        if source.suffix not in {".h", ".hpp", ".cc", ".cpp"} or "generated" in source.parts:
            continue
        for line_number, line in enumerate(source.read_text().splitlines(), 1):
            if not (match := INCLUDE.match(line)):
                continue
            header = match[1]
            relative = (source.parent / header).resolve()
            paths = [header]
            if relative.is_relative_to(ROOT):
                paths.append(relative.relative_to(ROOT).as_posix())
            if any(path.startswith(forbidden) and not path.startswith("transport/generated/")
                   for path in paths):
                errors.append(f"{source.relative_to(ROOT)}:{line_number}: {header}")

if errors:
    raise SystemExit("\n".join(errors))
