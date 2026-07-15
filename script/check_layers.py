"""Fail the build if sentrygrid.core imports anything but the standard library.

The core decides what an incident is and what may be done about it. Keeping
Kubernetes, HTTP and Prometheus clients out of it is what lets every decision
be tested from plain data, so the rule is checked rather than trusted.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

CORE = Path("src/sentrygrid/core")
STDLIB = sys.stdlib_module_names


def violations(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                continue
            names = [node.module or ""]
        else:
            continue
        for name in names:
            inside = name == "sentrygrid.core" or name.startswith("sentrygrid.core.")
            if name.split(".")[0] in STDLIB or inside:
                continue
            found.append(f"{path}:{node.lineno}: core imports {name}")
    return found


def main() -> int:
    failures = [line for path in sorted(CORE.rglob("*.py")) for line in violations(path)]
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print("layers ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
