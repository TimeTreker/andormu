# REPO-0001 — Independent projects in one repository

**Status** Accepted

## Context

The repository began with the Timeways workflow engine. A later proposal added a vehicle scheduler under the workflow documentation. That location made a separate project look like an extension of the workflow engine.

## Decision

[Cloud](../cloud/README.md) and [Edge](../edge/README.md) are independent projects. Each directory contains the documents and decisions needed to work on that project in isolation. The root provides navigation and repository administration.

Each project defines its own graph language, execution semantics, interfaces, runtime, tests, toolchain, versioning and release process. Neither depends on the other. There is no shared DAG core, compatibility suite, wire protocol or coordinated release requirement.

## Consequences

- Each project can change its definitions of readiness, completion and recovery independently.
- Product decisions and review criteria stay under the owning project. Approval in one project has no effect on the other.
- The original ADRs 0001–0018 retain their identifiers and statuses under [cloud/adr](../cloud/adr/). They concern the Timeways engine. Cite product decisions with their project path.
- A project can adopt an idea from elsewhere on its own merits. Similar terminology carries no compatibility promise.

## Alternatives considered

A common runtime would couple unrelated timing and recovery requirements. Separate repositories would also provide isolation, but would split discovery and repository administration. Separate project directories provide the desired ownership boundary today.
