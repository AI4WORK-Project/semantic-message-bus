<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Optional knowledge-graph sink (P4)

Not implemented in this repository — P4 is triggered on demand (S5, Q13)
once a pilot identifies a concrete cross-event query or inference use case.

When it is: this directory holds the GraphDB Kafka Sink Connector
configuration that consumes the semantic topic(s) and loads them into the
triplestore (spec §4.5, §6). It is configuration, not code — no custom
connector is expected unless GraphDB is swapped for the fully open-source
Jena Fuseki fallback (spec §6), which needs a small custom sink.

Failure isolation (spec §4.5): this connector runs as a separate consumer
group of the semantic topic. If the triplestore or the connector is down,
the semantic topic retains events and the validation path (P1–P3) is
unaffected.
