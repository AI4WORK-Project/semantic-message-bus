#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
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
  # --ignore-scripts: prefix-ns's preinstall downloads prefix.cc's table, which
  # breaks the build when prefix.cc is down and makes the output depend on it.
  # Its bundled 2017 table is used instead, with the two namespaces our RML
  # needs that it lacks or has stale.
  docker run --rm -v "$ROOT/artefacts":/a -w /a node:22-alpine sh -ec "
    npm i -s --no-audit --no-fund --ignore-scripts --prefix /p @rmlio/yarrrml-parser@${PARSER_VERSION} >/dev/null 2>&1 \
      || npm i --no-audit --no-fund --ignore-scripts --prefix /p @rmlio/yarrrml-parser@${PARSER_VERSION} >&2
    node -e '
      const f = \"/p/node_modules/prefix-ns/data.json\", d = require(f);
      d[\"@context\"].fnml = \"http://semweb.mmlab.be/ns/fnml#\";
      d[\"@context\"].fno = \"https://w3id.org/function/ontology#\";
      require(\"fs\").writeFileSync(f, JSON.stringify(d));'
    /p/node_modules/.bin/yarrrml-parser -i '$rel' -o /tmp/out.ttl >/dev/null
    cat /tmp/out.ttl" > "$out.body"
  # The generated file carries the same licence header as its YARRRML source.
  { printf '# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.\n# SPDX-License-Identifier: MIT\n'
    printf '# Generated from %s by tools/compile-mappings.sh; do not edit.\n' "$(basename "$src")"
    cat "$out.body"; } > "$out.new"
  rm -f "$out.body"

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
