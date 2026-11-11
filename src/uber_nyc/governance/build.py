from __future__ import annotations

import argparse
import sys

from uber_nyc.config import REPO_ROOT, get_settings
from uber_nyc.governance.apply import apply_all
from uber_nyc.governance.contracts import (
    GENERATED,
    ContractError,
    load_contracts,
    render,
)


def main() -> int:
    """Validate the contracts and write the generated files; optionally apply them.

    Without options, regenerates GENERATED_DIR (removing files no contract produces).
    `--check` only compares, for use before committing. `--apply` also applies everything
    to the running platform.

    Returns:
        0 on success; 1 if a contract is invalid or, with --check, generated files are stale.
    """
    ap = argparse.ArgumentParser(description="Validate data contracts, generate governance files, apply them.")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="fail if generated files are out of date")
    mode.add_argument("--apply", action="store_true", help="also apply to the running platform")
    args = ap.parse_args()

    try:
        contracts = load_contracts()
    except ContractError as exc:
        print(f"FAIL  {exc}")
        return 1
    files = render(contracts)
    print(f"{len(contracts)} contracts valid: " + ", ".join(c.dataset for c in contracts))

    if args.check:
        stale = [p for p, text in files.items() if not p.exists() or p.read_text() != text]
        stale += [p for p in GENERATED.rglob("*") if p.is_file() and p not in files]
        if stale:
            print("FAIL  generated files out of date (run make governance):")
            print("\n".join(f"  {p.relative_to(REPO_ROOT)}" for p in stale))
            return 1
        print("OK  generated files are up to date")
        return 0

    for old in GENERATED.rglob("*"):
        if old.is_file() and old not in files:
            old.unlink()
    for path, text in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    print(f"Wrote {len(files)} files to {GENERATED.relative_to(REPO_ROOT)}/")

    if args.apply:
        print("\nApplying to the platform:")
        apply_all(get_settings(), contracts)
        print("Applied.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
