<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Adding a consumer

For a team that wants to build something on top of a semantic topic — not
for adding a new source topic to be enriched (that's
[adding-producers.md](adding-producers.md)) and not for the pipeline's own
internal test consumers (that's [GUIDE.md](GUIDE.md)).

## Which topic to subscribe to

Look up the route in `artefacts/routing.yaml`, or ask the running pipeline
directly:

```bash
curl http://<pipeline-host>:8080/artefacts
```

Every enabled route lists its `semanticTopic`. For the manufacturing case
today, that's `mfg.schedule.output.semantic`. **Do not subscribe to the
original source topic expecting semantic content** — `mfg.schedule.output`
still carries the producer's native, un-enriched format, untouched (spec
S14), and always will.

## What you'll receive

**Key:** identical to the source record's key — if you were relying on
Kafka's partitioning/ordering guarantees on the original topic, they hold
here too.

**Value:** a JSON-LD document, always shaped the same way regardless of how
many individuals the event contains:

```json
{
  "@context": { "msws": "https://ontology.ai4work.eu/msws#", "sws": "https://ontology.ai4work.eu/sws#", "d": "https://data.ai4work.eu/", ... },
  "@graph": [
    ...
    { "@id": "d:drawer/3", "@type": "msws:Drawer", "msws:hasDrawerID": {"@value": "3", "@type": "xsd:integer"},
      "msws:holdsBoxType": {"@id": "d:boxtype/F"}, "msws:isEnabled": {"@value": "true", "@type": "xsd:boolean"}, ... },
    { "@id": "d:fillingtask/17", "@type": ["msws:FillingTask", "sws:Task"],
      "msws:fillsOrder": {"@id": "d:order/17"},
      "msws:waitsForTask": {"@id": "d:replenishtask/17/drawer-3"},
      "sws:assignedTo": {"@id": "d:operator/0"} },
    { "@id": "d:operator/0", "@type": ["msws:FillOperator", "sws:HumanActor"] },
    { "@id": "d:order/15", "@type": "msws:PackagingOrder", "msws:hasOrderID": {"@value": "15", "@type": "xsd:integer"},
      "msws:hasPackagingBox": {"@id": "d:boxtype/A"} },
    { "@id": "d:replenishtask/17/drawer-3", "@type": ["msws:ReplenishTask", "sws:Task"],
      "msws:hasDrawerID": {"@value": "3", "@type": "xsd:integer"},
      "msws:replenishWith": {"@id": "d:boxtype/F"}, "msws:replenishesDrawer": {"@id": "d:drawer/3"} },
    ...
  ]
}
```

(Excerpt of what `valid-schedule.json` produces; the full expected graph is
[`valid-schedule.expected.ttl`](../artefacts/tests/manufacturing/valid-schedule.expected.ttl).
The manufacturing route maps operators, order assignments, orders, filling
tasks, box types, drawers and replenishments. It does not carry per-order
dates or dimensions, the order of an operator's work, or solver metadata —
the scheduler's output encodes those by array position, which RML cannot
read ([findings.md](findings.md) F9, Q16).)

Every node has an `@id` (globally unique, content-derived — see
[Identity](#identity-you-can-rely-on) below) and at least one `@type` — this
is enforced on every record, not just promised: an untyped node (e.g. a
reference to something the event doesn't describe) sends the record to the
dead-letter topic instead. Individuals are always in the instance namespace
(`https://data.ai4work.eu/`, placeholder pending Q1), classes and properties
always in a vocabulary namespace (S8). Nodes
and their properties are in a **fixed canonical order** (sorted by `@id`,
`@id`/`@type` keys first) — don't write code that depends on array/message
ordering matching the source payload's order, and do expect byte-identical
output if the same source event is reprocessed.

**Headers** — read these before you read the body:

| Header | Use it to... |
|---|---|
| `ai4work.route.id` | Confirm which route produced this (useful if you ever consume more than one semantic topic with shared handling code) |
| `ai4work.ontology.version` / `.mapping.version` / `.shapes.version` | Detect a version change and branch your parsing logic if you need to support a transition window (see [Handling version changes](#handling-version-changes)) |
| `ai4work.pipeline.version` | Debugging/support — which pipeline release produced this record |
| `ai4work.source.topic` / `.partition` / `.offset` | Trace back to the exact original record if you ever need to cross-reference the raw payload |

Full header name constants:
[`SemanticHeaders.java`](../pipeline/src/main/java/eu/ai4work/semantic/model/SemanticHeaders.java).
The `ai4work.*` headers are always written by the pipeline itself: a
producer header in that namespace is never carried through, so provenance
and versions can be trusted. Any other producer header (e.g. `traceparent`)
arrives unchanged.

## Delivery semantics you can rely on

- **At-least-once.** You may see the same event more than once (spec §8.3)
  — a rebalance, a retry, a replay after a dead-letter fix can all cause it.
- **Idempotent by construction.** Every individual's `@id` is derived
  deterministically from message content (S7) — reprocessing the same
  source event produces the *same* IRIs and the *same* JSON-LD, byte for
  byte. If your consumer's own storage keys on `@id` (e.g. upserts into a
  database keyed by IRI), duplicates are harmless without any dedup logic
  of your own.
- **No ordering guarantee across keys**, same as any Kafka topic — ordering
  is only guaranteed per partition/key, exactly as it was on the source
  topic.

## Identity you can rely on

Every `@id` is a stable, global IRI — not a message-local reference (S7/S8).
The same real-world entity (an order, an operator, a task) gets the same
`@id` every time it appears, in every message, across every event it's
mentioned in. This is what makes it safe to:

- Accumulate history across events (e.g., build a per-order history by
  keying on `d:order/15` across many messages).
- Cross-reference an entity mentioned in two different events without a
  join key of your own.

Two current exceptions in the manufacturing route, both waiting on the
producer:

- **Operator IRIs are schedule-local.** `d:operator/0` is minted from the
  scheduler's positional index `0..operators-1`, not from a person or
  station, so `d:operator/0` in two schedules is not necessarily the same
  human ([findings.md](findings.md) F10). Use it to group work *within one
  message*; do not key history on it across messages.
- **Task IRIs are order-scoped, not schedule-scoped.** `d:fillingtask/15`
  and `d:replenishtask/17/drawer-3` carry no schedule identifier, because the
  scheduler's output has none; if the same order is re-planned, the next
  schedule describes the same task IRI ([findings.md](findings.md) F7).

IRIs are **names, not URLs** — nothing dereferences them over HTTP, and you
shouldn't try to either (spec §4.4).

## Handling version changes

A rolling upgrade can briefly produce a mix of old- and new-version records
across partitions (S10/S11) — this is by design, not a bug to work around.
If your consumer cares:

- Read `ai4work.ontology.version` / `.mapping.version` / `.shapes.version`
  and branch if you need to handle two shapes of the same class
  differently during a transition.
- If you don't branch, the safe default is to **ignore properties/types you
  don't recognize** rather than fail on them — an additive ontology change
  (a new optional property) should never break an existing consumer that
  wasn't updated for it.
- Coordinate the actual cutover with whoever owns the pipeline (per
  [CONTRIBUTING.md](../CONTRIBUTING.md)) before a mapping/shapes change that
  removes or renames something you depend on — that's exactly what the
  project's regular coordination channels are for (S12).

## If a message you expected never arrives

It may have failed validation. Check the route's dead-letter topic
(`deadLetterTopic` in `routing.yaml`, `semantic.dead-letter` by default,
shared across routes unless overridden) for the same `ai4work.source.*`
provenance headers you'd expect on the semantic topic. See
[docs/runbooks/dead-letter-replay.md](runbooks/dead-letter-replay.md) for
how to read the envelope and what happens once it's fixed and replayed.

## Example: a minimal consumer (Java)

```java
Properties props = new Properties();
props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092");
props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
    consumer.subscribe(List.of("mfg.schedule.output.semantic"));
    while (true) {
        for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofSeconds(1))) {
            String ontologyVersion = header(record, "ai4work.ontology.version");
            JsonObject doc = Json.createReader(new ByteArrayInputStream(record.value())).readObject();
            for (JsonValue node : doc.getJsonArray("@graph")) {
                // handle each typed individual — @id, @type, and its properties
            }
        }
    }
}
```

Use whatever JSON-LD or plain-JSON library fits your stack; nothing about
the contract requires a JSON-LD-aware parser if you only need specific
fields — the document is valid JSON either way, and the `@context` is
always present if you do want to expand/compact it with one.

## Example: reacting by type, not by field (the P3 pattern)

The point of the semantic topic is that a consumer can select what it cares
about **by ontology class**, with no knowledge of any producer's native
format. The reference consumer used by the end-to-end suite
([`ReplenishmentAlertConsumer`](../pipeline/src/test/java/eu/ai4work/semantic/e2e/ReplenishmentAlertConsumer.java),
scenario E2E-10) parses each record into an RDF model and reacts to every
node typed `msws:ReplenishTask`:

```java
Model model = ModelFactory.createDefaultModel();
RDFParser.fromString(new String(record.value(), UTF_8), Lang.JSONLD).parse(model);
for (Resource task : model.listSubjectsWithProperty(RDF.type, model.createResource(MSWS + "ReplenishTask")).toList()) {
    int drawer = task.getProperty(model.createProperty(MSWS + "hasDrawerID")).getInt();
    Resource with = task.getProperty(model.createProperty(MSWS + "replenishWith")).getResource();
    // the filling task that waits for this replenishment, and the operator it is assigned to
    Resource blocked = model.listSubjectsWithProperty(model.createProperty(MSWS + "waitsForTask"), task)
            .nextOptional().orElse(null);
    Statement op = blocked == null ? null : blocked.getProperty(model.createProperty(SWS + "assignedTo"));
    // ... raise Alert(task, drawer, replenishWith, blockedTask, operator)
}
```

For `valid-schedule.json` that is one alert: task
`d:replenishtask/17/drawer-3`, drawer 3, replenish with `d:boxtype/F`,
blocked task `d:fillingtask/17`, operator `d:operator/0`. The operator IRI
is only used to address alerts within that one schedule, which is safe
while operator IRIs are schedule-local (see [Identity](#identity-you-can-rely-on)).

It contains none of the scheduler's field names (`drawer`, `order_id`,
`operator_order_lists`, `drawer_box_mapping`). A second producer mapped to
the same ontology would trigger the same alerts with no change to the
consumer.

## Testing your consumer locally

Bring up the local dev stack ([GUIDE.md §1.2](GUIDE.md#12-local-dev-stack-fastest-way-to-see-it-work)),
produce the real sample payload, and point your consumer at
`mfg.schedule.output.semantic`:

```bash
docker compose up --build -d
# create topics, then:
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic mfg.schedule.output \
  < <(tr -d '\n' < artefacts/tests/manufacturing/valid-schedule.json)
```

Your consumer should see one JSON-LD event with the `@graph` shown at the
top of this document. Try `invalid-schedule.json` too, to confirm your
consumer correctly sees *nothing* on the semantic topic for a message that
fails validation (it lands on the dead-letter topic instead).
