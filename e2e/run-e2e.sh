#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# =====================================================================
# End-to-end test of the AI4Work semantic bus against a real Kafka broker.
# Test plan and scenario catalogue: docs/testing/E2E-TEST-PLAN.md
#
#   ./e2e/run-e2e.sh                 # everything, then tear down
#   ./e2e/run-e2e.sh --keep          # leave the stack running afterwards
#   ./e2e/run-e2e.sh --skip-upgrade  # functional suite only
#   ./e2e/run-e2e.sh --skip-secure   # no secured-broker phase
#   ./e2e/run-e2e.sh --load=6000 --rate=200
#
# Phases:  build -> fail-fast startup checks -> provision topics ->
#          functional suite (JUnit, -Pe2e) -> multi-instance rolling upgrade ->
#          secured broker (SASL/SCRAM + ACLs)
# Output:  e2e/reports/<UTC timestamp>/  (summary.md, results.tsv, logs,
#          surefire XML, rolling-upgrade.json)
#
# Requires only Docker (with compose v2). Written for bash 3.2 (macOS) too.
# =====================================================================
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
E2E="$ROOT/e2e"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
REPORT="$E2E/reports/$TS"
PROJECT="sembus-e2e"
NETWORK="${PROJECT}_default"
IMAGE="sembus-pipeline:e2e"
V2_VERSION="9.0.0-e2e-upgrade"   # any version other than v1's; sorts above it

KEEP=0
SKIP_UPGRADE=0
SKIP_FAILFAST=0
SKIP_SECURE=0
LOAD_COUNT=3000
LOAD_RATE=100
for arg in "$@"; do
  case "$arg" in
    --keep) KEEP=1 ;;
    --skip-upgrade) SKIP_UPGRADE=1 ;;
    --skip-failfast) SKIP_FAILFAST=1 ;;
    --skip-secure) SKIP_SECURE=1 ;;
    --load=*) LOAD_COUNT="${arg#*=}" ;;
    --rate=*) LOAD_RATE="${arg#*=}" ;;
    -h|--help) sed -n '2,22p' "$0"; exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

mkdir -p "$REPORT"
: > "$REPORT/results.tsv"

compose() { docker compose -f "$E2E/docker-compose.e2e.yml" -p "$PROJECT" "$@"; }
log() { printf '\n==> %s\n' "$*"; }

# record <id> <name> <PASS|FAIL> <detail>
record() {
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" >> "$REPORT/results.tsv"
  printf '   [%s] %s %s — %s\n' "$3" "$1" "$2" "$4"
}

cleanup() {
  log "Collecting logs into $REPORT"
  compose --profile upgrade --profile tools --profile secure logs --no-color > "$REPORT/stack.log" 2>&1 || true
  docker rm -f "${PROJECT}-load" >/dev/null 2>&1 || true
  if [ "$KEEP" -eq 0 ]; then
    log "Tearing down the stack"
    compose --profile upgrade --profile tools --profile secure down -v --remove-orphans >/dev/null 2>&1 || true
  else
    log "Stack left running (--keep). Tear down with:"
    echo "   docker compose -f e2e/docker-compose.e2e.yml -p $PROJECT --profile upgrade --profile tools --profile secure down -v"
  fi
}
trap cleanup EXIT

wait_http() { # wait_http <url> <seconds>
  local i=0
  while [ "$i" -lt "$2" ]; do
    if curl -sf "$1" >/dev/null 2>&1; then return 0; fi
    sleep 2; i=$((i + 2))
  done
  return 1
}

consumer_lag() { # total lag of the pipeline's consumer group on the source topic
  compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group ai4work-semantic-bus 2>/dev/null \
    | awk '$2=="mfg.schedule.output" && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'
}

# expect_startup_failure <id> <name> <log pattern> [extra docker run args...]
expect_startup_failure() {
  local id="$1" name="$2" pattern="$3"; shift 3
  local cname="${PROJECT}-failfast-${id}" i=0 running exit_code
  docker rm -f "$cname" >/dev/null 2>&1 || true
  if ! docker run -d --name "$cname" --network "$NETWORK" \
      -e SEMBUS_BOOTSTRAP_SERVERS=kafka:9092 -e SEMBUS_TOPIC_VERIFY_TIMEOUT_SECONDS=20 \
      "$@" "$IMAGE" > "$REPORT/${id}.run.txt" 2>&1; then
    record "$id" "$name" FAIL "the container could not be started: $(tail -1 "$REPORT/${id}.run.txt")"
    return
  fi
  while [ "$i" -lt 120 ]; do
    running="$(docker inspect -f '{{.State.Running}}' "$cname" 2>/dev/null || echo false)"
    [ "$running" = "false" ] && break
    sleep 2; i=$((i + 2))
  done
  exit_code="$(docker inspect -f '{{.State.ExitCode}}' "$cname" 2>/dev/null || echo "?")"
  docker logs "$cname" > "$REPORT/${id}.log" 2>&1 || true
  docker rm -f "$cname" >/dev/null 2>&1 || true
  if [ "$running" != "false" ]; then
    record "$id" "$name" FAIL "process still running after 120s (it should refuse to start)"
  elif [ "$exit_code" = "0" ]; then
    record "$id" "$name" FAIL "exited 0"
  elif grep -q "$pattern" "$REPORT/${id}.log"; then
    record "$id" "$name" PASS "refused to start (exit $exit_code) with: $pattern"
  else
    record "$id" "$name" FAIL "exit $exit_code, but the log does not say: $pattern (see ${id}.log)"
  fi
}

# ---------------------------------------------------------------- preflight
# Readiness is polled on host ports 18080/18081: a foreign service already
# listening there would answer and make a failed start look healthy.
for port in 18080 18081; do
  if curl -s -o /dev/null --max-time 2 "http://localhost:$port/" 2>/dev/null; then
    record PREFLIGHT "host port $port free" FAIL "something already answers on localhost:$port — stop it or free the port"
    exit 1
  fi
done

# ---------------------------------------------------------------- 0. build
log "Building the pipeline image ($IMAGE)"
docker volume create sembus-m2 >/dev/null
if docker build -t "$IMAGE" "$ROOT" > "$REPORT/build.log" 2>&1; then
  record BUILD "pipeline image" PASS "$(docker image inspect -f '{{.Id}}' "$IMAGE" | cut -c1-19)"
else
  record BUILD "pipeline image" FAIL "see build.log"; exit 1
fi

log "Preparing derived artefact sets (upgrade target, deliberately inconsistent set)"
V1="$(awk '/^ontologyVersion:/ {print $2}' "$ROOT/artefacts/manifest.yaml")"
rm -rf "$E2E/.work"; mkdir -p "$E2E/.work"
cp -R "$ROOT/artefacts" "$E2E/.work/artefacts-v2"
sed -i.bak "s/^ontologyVersion: .*/ontologyVersion: $V2_VERSION/" "$E2E/.work/artefacts-v2/manifest.yaml"
for f in "$E2E/.work/artefacts-v2"/ontologies/*.ttl; do
  sed -i.bak "s/owl:versionInfo \"$V1\"/owl:versionInfo \"$V2_VERSION\"/" "$f"
done
cp -R "$ROOT/artefacts" "$E2E/.work/artefacts-broken"
sed -i.bak "s/^ontologyVersion: .*/ontologyVersion: 9.9.9-mismatch/" "$E2E/.work/artefacts-broken/manifest.yaml"
find "$E2E/.work" -name '*.bak' -delete
echo "   v1 ontology version: $V1   upgrade target: $V2_VERSION"

# ---------------------------------------------------------------- 1. kafka
log "Starting Kafka (KRaft, auto topic creation disabled)"
compose up -d kafka >/dev/null 2>&1
i=0
until [ "$(docker inspect -f '{{.State.Health.Status}}' "${PROJECT}-kafka-1" 2>/dev/null)" = "healthy" ]; do
  sleep 2; i=$((i + 2))
  if [ "$i" -ge 120 ]; then record KAFKA "broker healthy" FAIL "not healthy after 120s"; exit 1; fi
done
record KAFKA "broker healthy" PASS "apache/kafka:4.3.2 after ${i}s"

# ---------------------------------------------------------------- 2. fail-fast
if [ "$SKIP_FAILFAST" -eq 0 ]; then
  log "Fail-fast startup checks (before any topic exists)"
  expect_startup_failure E2E-F1 "missing topics refuse startup (§7)" \
    "Topics required by the routing registry do not exist"
  expect_startup_failure E2E-F2 "inconsistent artefacts refuse deployment (S10/S13)" \
    "refusing to deploy" -v "$E2E/.work/artefacts-broken:/artefacts:ro"
fi

# ---------------------------------------------------------------- 3. topics
log "Provisioning topics with explicit retention"
if compose run --rm topics > "$REPORT/topics.txt" 2>&1; then
  record E2E-T "topics provisioned (retention: semantic 7d, dead-letter 30d; SCRAM users + ACLs)" PASS "see topics.txt"
else
  record E2E-T "topics provisioned" FAIL "see topics.txt"; exit 1
fi

# ---------------------------------------------------------------- 4. pipeline
log "Starting the pipeline (v1, 2 stream threads, 3 partitions)"
compose up -d pipeline >/dev/null 2>&1
if wait_http "http://localhost:18080/readyz" 180; then
  record E2E-R "pipeline ready" PASS "/readyz 200"
else
  record E2E-R "pipeline ready" FAIL "/readyz not 200 after 180s"; exit 1
fi

# ---------------------------------------------------------------- 5. functional
log "Functional suite (JUnit, mvn -Pe2e)"
rm -rf "$ROOT/pipeline/target/surefire-reports"
compose run --rm runner mvn -B test -Pe2e > "$REPORT/functional.log" 2>&1
FUNCTIONAL_RC=$?
cp -R "$ROOT/pipeline/target/surefire-reports" "$REPORT/surefire" 2>/dev/null || true
python3 "$E2E/parse-results.py" "$REPORT" \
  "$ROOT/pipeline/src/test/java/eu/ai4work/semantic/e2e/EndToEndIT.java"
PARSE_RC=$?
# "0 tests run, BUILD SUCCESS" must fail too: parse-results.py fails any
# declared scenario that did not run, and we flag a mvn failure it missed.
if [ "$FUNCTIONAL_RC" -ne 0 ] && [ "$PARSE_RC" -eq 0 ]; then
  record E2E-SUITE "functional suite" FAIL "mvn exited $FUNCTIONAL_RC (see functional.log)"
fi

# ---------------------------------------------------------------- 6. rolling upgrade
if [ "$SKIP_UPGRADE" -eq 0 ]; then
  log "E2E-12: multi-instance rolling upgrade ($V1 -> $V2_VERSION) under load ($LOAD_COUNT events @ ${LOAD_RATE}/s)"
  compose run --rm runner bash -c \
    "mvn -B -q test-compile dependency:build-classpath -Dmdep.outputFile=target/e2e-cp.txt -Dmdep.includeScope=test" \
    > "$REPORT/load-build.log" 2>&1
  RUN=$(( $(date +%s) % 100000 ))
  LOAD_CMD='java -cp "target/classes:target/test-classes:$(cat target/e2e-cp.txt)" eu.ai4work.semantic.e2e.E2eLoad'
  # Phase A (first 90%) covers v2 joining and v1 stopping; phase B (the tail the verifier
  # checks) starts only once v1 is gone, so slow runners cannot leave v1 in the tail.
  TAIL_FROM=$(( LOAD_COUNT * 9 / 10 ))  # keep in step with E2eLoad.verify
  docker rm -f "${PROJECT}-load" >/dev/null 2>&1 || true
  compose run -d --name "${PROJECT}-load" runner bash -c \
    "$LOAD_CMD produce --run=$RUN --count=$TAIL_FROM --rate=$LOAD_RATE" >/dev/null

  sleep 8
  echo "   starting pipeline-v2 ($V2_VERSION) alongside v1"
  compose --profile upgrade up -d pipeline-v2 >/dev/null 2>&1
  if wait_http "http://localhost:18081/readyz" 180; then
    V2_REPORTED="$(curl -s http://localhost:18081/artefacts | python3 -c 'import json,sys; print(json.load(sys.stdin)["artefacts"]["ontologyVersion"])')"
    record E2E-12a "v2 instance joins the group" PASS "/readyz 200, reports ontologyVersion $V2_REPORTED"
  else
    record E2E-12a "v2 instance joins the group" FAIL "/readyz not 200 after 180s"
  fi

  sleep 8
  echo "   stopping v1 gracefully (SIGTERM, Kafka Streams close)"
  if [ "$(docker inspect -f '{{.State.Running}}' "${PROJECT}-load" 2>/dev/null)" = "true" ]; then
    STOP_WHEN="while phase A was still producing"
  else
    STOP_WHEN="after phase A ended (slow v2 start)"
  fi
  compose stop -t 60 pipeline >/dev/null 2>&1
  record E2E-12b "v1 stopped gracefully mid-stream" PASS "compose stop -t 60, $STOP_WHEN"

  LOAD_RC="$(docker wait "${PROJECT}-load")"
  docker logs "${PROJECT}-load" > "$REPORT/load-produce.log" 2>&1 || true
  docker rm -f "${PROJECT}-load" >/dev/null 2>&1 || true
  echo "   phase B: producing events $TAIL_FROM..$((LOAD_COUNT - 1)) on v2 only"
  compose run --rm runner bash -c \
    "$LOAD_CMD produce --run=$RUN --from=$TAIL_FROM --count=$LOAD_COUNT --rate=$LOAD_RATE" \
    >> "$REPORT/load-produce.log" 2>&1
  LOAD_RC_B=$?
  [ "$LOAD_RC" = "0" ] && [ "$LOAD_RC_B" = "0" ] || \
    record E2E-12c "load producer" FAIL "exit $LOAD_RC / $LOAD_RC_B (see load-produce.log)"

  echo "   waiting for the consumer group to drain"
  i=0; zero=0
  while [ "$i" -lt 240 ]; do
    lag="$(consumer_lag)"
    if [ "$lag" = "0" ]; then zero=$((zero + 1)); else zero=0; fi
    [ "$zero" -ge 2 ] && break
    sleep 3; i=$((i + 3))
  done
  echo "   lag after ${i}s: $lag"

  compose run --rm runner bash -c \
    "$LOAD_CMD verify --run=$RUN --count=$LOAD_COUNT --expect-versions=$V1,$V2_VERSION --report=/repo/e2e/reports/$TS/rolling-upgrade.json" \
    > "$REPORT/load-verify.log" 2>&1
  if [ $? -eq 0 ]; then
    record E2E-12 "rolling upgrade under load: no loss, both versions, tail on v2 (P2 exit)" PASS \
      "$(python3 -c "import json;r=json.load(open('$REPORT/rolling-upgrade.json'));print(f\"{r['distinctDelivered']}/{r['produced']} delivered, {r['duplicates']} duplicates, per version {r['recordsPerOntologyVersion']}\")")"
  else
    record E2E-12 "rolling upgrade under load (P2 exit)" FAIL "see load-verify.log / rolling-upgrade.json"
  fi
fi

# ---------------------------------------------------------------- 7. secured broker
if [ "$SKIP_SECURE" -eq 0 ]; then
  log "Secured broker: SASL_PLAINTEXT / SCRAM-SHA-512, least-privilege ACLs (E2E-S1…S3)"
  # The plaintext instances must not publish the probe record too.
  compose --profile upgrade stop -t 60 pipeline pipeline-v2 >/dev/null 2>&1
  # An array: the repository path may contain spaces. Later -e flags
  # override the plaintext bootstrap set by expect_startup_failure.
  SECURE_ARGS=(-e SEMBUS_BOOTSTRAP_SERVERS=kafka:9094 -v "$E2E/secure:/config/kafka:ro")

  expect_startup_failure E2E-S2 "wrong SASL password refuses startup" "Authentication failed" \
    "${SECURE_ARGS[@]}" -e SEMBUS_KAFKA_PROPERTIES_FILE=/config/kafka/sembus-wrong-password.properties
  expect_startup_failure E2E-S3 "missing dead-letter ACL refuses startup (Q8)" "TopicAuthorizationException" \
    "${SECURE_ARGS[@]}" -e SEMBUS_KAFKA_PROPERTIES_FILE=/config/kafka/sembus-no-dlq.properties \
    -e SEMBUS_APPLICATION_ID=ai4work-semantic-bus-secure

  compose --profile secure up -d pipeline-secure >/dev/null 2>&1
  if wait_http "http://localhost:18082/readyz" 180; then
    PROBE_KEY="secure-probe-$(date +%s)"
    python3 -c 'import json,sys; print(sys.argv[2] + "|" + json.dumps(json.load(open(sys.argv[1]))))' \
        "$ROOT/artefacts/tests/manufacturing/valid-schedule.json" "$PROBE_KEY" \
      | compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
          --topic mfg.schedule.output --property parse.key=true --property key.separator='|' >/dev/null 2>&1
    found=""; i=0
    while [ "$i" -lt 90 ] && [ -z "$found" ]; do
      compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
        --topic mfg.schedule.output.semantic --from-beginning --timeout-ms 10000 \
        --property print.key=true --property print.headers=true 2>/dev/null \
        | grep "$PROBE_KEY" > "$REPORT/E2E-S1.record.txt"
      grep -q "ai4work.pipeline.version:e2e-secure" "$REPORT/E2E-S1.record.txt" && found=1
      i=$((i + 15))
    done
    if [ -n "$found" ]; then
      record E2E-S1 "enrichment over SASL/SCRAM with least-privilege ACLs" PASS \
        "probe $PROBE_KEY published to the semantic topic by the secured instance (E2E-S1.record.txt)"
    else
      record E2E-S1 "enrichment over SASL/SCRAM with least-privilege ACLs" FAIL "probe not on the semantic topic within 90s"
    fi

    curl -s http://localhost:18082/metrics > "$REPORT/metrics-secure.txt"
    missing_metrics=""
    for m in sembus_records_consumed_total kafka_consumer_fetch_manager_records_lag_max jvm_memory_used_bytes sembus_build_info; do
      grep -q "^$m" "$REPORT/metrics-secure.txt" || missing_metrics="$missing_metrics $m"
    done
    if [ -z "$missing_metrics" ]; then
      record E2E-M1 "metrics the PrometheusRule and dashboard query are exported" PASS "sembus_*, kafka_consumer_*, jvm_* (metrics-secure.txt)"
    else
      record E2E-M1 "metrics the PrometheusRule and dashboard query are exported" FAIL "missing:$missing_metrics"
    fi
  else
    record E2E-S1 "enrichment over SASL/SCRAM with least-privilege ACLs" FAIL "/readyz not 200 after 180s"
  fi
fi

# ---------------------------------------------------------------- 8. summary
PASSED="$(awk -F'\t' '$3=="PASS"' "$REPORT/results.tsv" | wc -l | tr -d ' ')"
FAILED="$(awk -F'\t' '$3=="FAIL"' "$REPORT/results.tsv" | wc -l | tr -d ' ')"
OVERALL="PASS"; [ "$FAILED" -gt 0 ] && OVERALL="FAIL"
{
  echo "# E2E run $TS — $OVERALL"
  echo
  echo "- Commit: \`$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo n/a)\`$(git -C "$ROOT" diff --quiet 2>/dev/null || echo ' (uncommitted changes)')"
  echo "- Image: \`$(docker image inspect -f '{{.Id}}' "$IMAGE" | cut -c1-19)\`"
  echo "- Docker: $(docker version --format '{{.Server.Version}}') on $(uname -sm)"
  echo "- Results: $PASSED passed, $FAILED failed"
  echo
  echo "| ID | Scenario | Result | Detail |"
  echo "|---|---|---|---|"
  awk -F'\t' '{gsub(/\|/, "\\|"); printf "| %s | %s | %s | %s |\n", $1, $2, $3, $4}' "$REPORT/results.tsv"
  echo
  echo "Scenario definitions: docs/testing/E2E-TEST-PLAN.md"
} > "$REPORT/summary.md"
log "Result: $OVERALL ($PASSED passed, $FAILED failed) — $REPORT/summary.md"
[ "$OVERALL" = "PASS" ]
