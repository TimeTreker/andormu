# ADR-0019 — Java for the Andormu Cloud control plane

**Status** Accepted

## Context

The Timeways control plane coordinates long-lived workflows, persists execution history and integrates with service and compute providers. The implementation needs transaction management, concurrent reconciliation and operational tooling.

## Decision

Target Java for the Cloud control plane. Keep the Bronze workflow contract portable across languages and providers. An adapter may invoke a service or job implemented in any language.

## Consequences

Select the JDK version, build tool, application framework and storage integrations within this project. Keep JVM types and serialization details out of the public workflow contract. The [design review](../review/PHASE0_REVIEW.md) and [coding entry criteria](../coding/ENTRY_CRITERIA.md) remain in force.
