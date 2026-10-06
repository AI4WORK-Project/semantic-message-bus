# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Validate every fixture JSON against FBK's solution schema (used by check-fbk-contract.sh)."""
import glob
import json
import sys

from jsonschema import Draft7Validator

schema_path, fixtures_dir = sys.argv[1], sys.argv[2]
validator = Draft7Validator(json.load(open(schema_path)))
failed = 0
for path in sorted(glob.glob(f"{fixtures_dir}/*.json")):
    name = path.rsplit("/", 1)[1]
    errors = sorted(validator.iter_errors(json.load(open(path))), key=lambda e: list(e.path))
    if not errors:
        print(f"  ok   {name}")
        continue
    failed += 1
    print(f"  FAIL {name}")
    for error in errors[:5]:
        location = "/".join(str(part) for part in error.path)
        print(f"       /{location}: {error.message}")
sys.exit(1 if failed else 0)
