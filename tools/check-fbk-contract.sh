#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# Checks the manufacturing route against the scheduler's *real* contract
# (FBK AI4WORK-Project/manufacturing-scheduler), at a pinned commit:
#
#   1. every fixture under artefacts/tests/manufacturing/ validates against
#      FBK's own JSON Schema (instance_solution_schema.json) — so a fixture
#      cannot drift away from what the scheduler actually emits (finding F8);
#   2. FBK's own example output maps to a conformant graph, with nothing
#      dropped (FbkUpstreamContractTest);
#   3. the pinned commit is compared with upstream HEAD, and a moved HEAD is
#      reported (not failed) so someone reviews the change and bumps FBK_REF.
#
# Usage: tools/check-fbk-contract.sh
#   FBK_DIR=<checkout>  use an existing checkout instead of cloning
#   FBK_REF=<commit>    override the pinned commit
#   FBK_SOLUTIONS=<dir> extra solver output (*.json responses of POST /schedule, e.g. for
#                       tests/instances/*.json) checked against FBK's schema and through
#                       mapping + shapes, in addition to FBK's own examples
# Needs Docker (and network access unless FBK_DIR is set).
set -euo pipefail

FBK_REPO="${FBK_REPO:-https://github.com/AI4WORK-Project/manufacturing-scheduler.git}"
# Pinned: the commit the fbk-solution mapping and shapes were written against.
FBK_REF="${FBK_REF:-f8b638dd08f095ed1eccbe6cc3e93e2b6e55f8e6}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

if [[ -z "${FBK_DIR:-}" ]]; then
  FBK_DIR="$(mktemp -d)"
  trap 'rm -rf "$FBK_DIR"' EXIT
  echo "== cloning $FBK_REPO @ ${FBK_REF:0:7}"
  git clone --quiet "$FBK_REPO" "$FBK_DIR"
  git -C "$FBK_DIR" checkout --quiet "$FBK_REF"
fi
FBK_DIR="$(cd "$FBK_DIR" && pwd)"
SOLUTION_MOUNT=(); SOLUTION_PROP=()
if [[ -n "${FBK_SOLUTIONS:-}" ]]; then
  FBK_SOLUTIONS="$(cd "$FBK_SOLUTIONS" && pwd)"
  SOLUTION_MOUNT=(-v "$FBK_SOLUTIONS":/solutions:ro)
  SOLUTION_PROP=(-Dfbk.solutions=/solutions)
  echo "== extra solver output: $FBK_SOLUTIONS ($(ls "$FBK_SOLUTIONS"/*.json | wc -l | tr -d ' ') files)"
fi
echo "== FBK checkout: $FBK_DIR ($(git -C "$FBK_DIR" rev-parse --short HEAD 2>/dev/null || echo 'not a git checkout'))"

echo "== 1/3 fixtures against FBK's JSON Schema"
docker run --rm \
  -v "$FBK_DIR":/fbk:ro -v "$ROOT/artefacts/tests/manufacturing":/fixtures:ro -v "$ROOT/tools":/tools:ro \
  python:3.12-alpine sh -c '
    pip install --quiet --disable-pip-version-check --root-user-action=ignore jsonschema==4.23.0 &&
    python /tools/fbk_schema_check.py /fbk/examples/instances/instance_solution_schema.json /fixtures'

if [[ -n "${FBK_SOLUTIONS:-}" ]]; then
  echo "== 1b/3 extra solver output against FBK's JSON Schema"
  docker run --rm \
    -v "$FBK_DIR":/fbk:ro -v "$FBK_SOLUTIONS":/fixtures:ro -v "$ROOT/tools":/tools:ro \
    python:3.12-alpine sh -c '
      pip install --quiet --disable-pip-version-check --root-user-action=ignore jsonschema==4.23.0 &&
      python /tools/fbk_schema_check.py /fbk/examples/instances/instance_solution_schema.json /fixtures'
fi

echo "== 2/3 FBK's example output through mapping + shapes"
docker run --rm \
  -v "$ROOT":/work -v "$FBK_DIR":/fbk:ro ${SOLUTION_MOUNT[@]+"${SOLUTION_MOUNT[@]}"} -v sembus-m2:/root/.m2 -w /work/pipeline \
  maven:3.9-eclipse-temurin-21 \
  mvn -B -q test -Dtest=FbkUpstreamContractTest -Dsurefire.failIfNoSpecifiedTests=false -Dfbk.dir=/fbk \
  ${SOLUTION_PROP[@]+"${SOLUTION_PROP[@]}"} \
  | grep -E "FBK contract:|Tests run|FAIL|ERROR" || true
REPORT="$ROOT/pipeline/target/surefire-reports/TEST-eu.ai4work.semantic.mapping.FbkUpstreamContractTest.xml"
if [[ ! -f "$REPORT" ]] || grep -q 'tests="0"' "$REPORT" || ! grep -q 'failures="0"' "$REPORT" \
   || ! grep -q 'errors="0"' "$REPORT" || grep -q 'skipped="[1-9]' "$REPORT"; then
  echo "FbkUpstreamContractTest did not pass — see $REPORT" >&2
  exit 1
fi

echo "== 3/3 upstream drift"
if upstream="$(GIT_TERMINAL_PROMPT=0 git ls-remote "$FBK_REPO" HEAD 2>/dev/null | cut -f1)" && [[ -n "$upstream" ]]; then
  if [[ "$upstream" == "$FBK_REF" ]]; then
    echo "  pinned commit is upstream HEAD"
  else
    echo "  NOTE upstream HEAD is ${upstream:0:7}, pinned ${FBK_REF:0:7}: review the diff of examples/instances/"
    echo "       and manufacturing/ output code, then re-run with FBK_REF=$upstream and bump the pin."
  fi
else
  echo "  upstream not reachable; drift not checked"
fi
echo "FBK contract check passed"
