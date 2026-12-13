# Andormu

This repository hosts two independent DAG projects. Start in the directory for the project you want to work on.

## [Andormu Cloud](cloud/README.md)

**Java · Design phase**

A durable workflow engine for Timeways. Cloud tracks workflow progress, admits logical work, dispatches attempts through execution adapters and recovers interrupted runs.

[Architecture](cloud/docs/01-architecture/OVERVIEW.md) · [Production workflow example](cloud/docs/01-architecture/PRODUCTION_DATA_LOOP_EXAMPLE.md) · [Design status](cloud/DESIGN_STATUS.md)

## [Andormu Edge](edge/README.md)

**C++ · Architecture proposal**

A real-time DAG runtime for vehicle computers. Edge compiles an application graph for a target device, schedules CPU and accelerator work across processes and controls when data becomes visible to consumers.

[车端调度设计](edge/docs/DESIGN.zh-CN.md) · [协议推演与评审用例](edge/docs/TRACES.zh-CN.md) · [Design review](edge/review/DESIGN_REVIEW.md)

## Repository

Each project owns its architecture, build, tests and releases. See the [repository decision](adr/REPO-0001-independent-projects.md) and [contribution guide](CONTRIBUTING.md).
