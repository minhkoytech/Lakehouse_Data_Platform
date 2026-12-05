"""CI gate: a contract change that breaks consumers needs a new major version.

For every contract that exists at the base commit, runs `datacontract breaking` (consumer
perspective: a removed field, a changed type, a tighter rule...). A breaking change passes
only if the contract's major version went up, so consumers see it coming, for example
through a new topic or table next to the old one.

Usage: python contracts/check_compatibility.py BASE_COMMIT
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

CONTRACTS = Path(__file__).resolve().parent


def major(contract: dict) -> int:
    return int(str(contract["version"]).split(".")[0])


def at_commit(commit: str, path: Path) -> str | None:
    relative = path.relative_to(CONTRACTS.parent).as_posix()
    shown = subprocess.run(["git", "show", f"{commit}:{relative}"], capture_output=True, text=True)
    return shown.stdout if shown.returncode == 0 else None


def main(base: str) -> int:
    if not base or set(base) == {"0"}:  # first push of a branch: nothing to compare with
        print("no base commit, skipping")
        return 0
    failures = 0
    for path in sorted(CONTRACTS.glob("*.odcs.yaml")):
        old_text = at_commit(base, path)
        if old_text is None:
            print(f"{path.name}: new contract")
            continue
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8") as f:
            f.write(old_text)
        breaking = subprocess.run(["datacontract", "breaking", f.name, str(path)]).returncode != 0
        Path(f.name).unlink()
        old, new = yaml.safe_load(old_text), yaml.safe_load(path.read_text(encoding="utf-8"))
        if breaking and major(new) <= major(old):
            print(
                f"::error file=contracts/{path.name}::breaking change without a new major "
                f"version ({old['version']} -> {new['version']})"
            )
            failures += 1
        else:
            print(f"{path.name}: {'breaking, new major version' if breaking else 'compatible'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else ""))
