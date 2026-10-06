<!--
SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
SPDX-License-Identifier: MIT
-->
# Secured-broker phase (E2E-S1…S3)

Test-only credentials for the local E2E broker's SASL_PLAINTEXT listener
(`kafka:9094`, SCRAM-SHA-512). They exist only inside the throw-away
`sembus-e2e` Docker network and are created by the `topics` service on every
run. Never reuse them anywhere else.

| File | Principal | ACLs (created by `topics`) |
|---|---|---|
| `sembus.properties` | `User:sembus` | Read+Describe `mfg.schedule.output`; Write+Describe `mfg.schedule.output.semantic`, `semantic.dead-letter`; Read group `ai4work-semantic-bus-secure` — the least-privilege set proposed for Q8 |
| `sembus-no-dlq.properties` | `User:sembus-no-dlq` | the same, **without** the dead-letter topic |
| `sembus-wrong-password.properties` | `User:sembus` | wrong password |

Clients on the PLAINTEXT listener (tests, tooling) are `User:ANONYMOUS`, a
super user, so the rest of the suite is unaffected by the authorizer.
