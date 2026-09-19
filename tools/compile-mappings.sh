#!/usr/bin/env bash
# Compile every YARRRML mapping under artefacts/mappings to RML Turtle.
#
# YARRRML is the human-authored source (S3); the compiled RML is what the
# pipeline loads, and is committed so that a build never depends on npm.
# Run with --check to fail when the committed RML is stale (used by CI).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PARSER_VERSION="${YARRRML_PARSER_VERSION:-1.10.0}"
MODE="${1:-write}"
status=0

while IFS= read -r -d '' src; do
  rel="${src#"$ROOT"/artefacts/}"
  out="${src%.yarrrml.yml}.rml.ttl"
  echo "compiling $rel"
  docker run --rm -v "$ROOT/artefacts":/a -w /a node:22-alpine \
    npx -y "@rmlio/yarrrml-parser@${PARSER_VERSION}" -i "$rel" -o "/tmp/out.ttl" >/dev/null 2>&1
  docker run --rm -v "$ROOT/artefacts":/a -w /a node:22-alpine \
    sh -c "npx -y @rmlio/yarrrml-parser@${PARSER_VERSION} -i '$rel' -o /tmp/out.ttl >/dev/null 2>&1; cat /tmp/out.ttl" > "$out.new"

  if [[ "$MODE" == "--check" ]]; then
    if ! diff -q "$out" "$out.new" >/dev/null 2>&1; then
      echo "STALE: $out does not match the compilation of $rel" >&2
      diff -u "$out" "$out.new" | head -40 >&2 || true
      status=1
    fi
    rm -f "$out.new"
  else
    mv "$out.new" "$out"
  fi
done < <(find "$ROOT/artefacts/mappings" -name '*.yarrrml.yml' -print0)

exit $status
