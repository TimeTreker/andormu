# Proposed Future Layout — illustrative only

No directories below should be created until the Design Gate.

```text
src/
  domain/
  application/
  api/
  persistence/
  events/
  reconcile/
  adapters/
  query/

contracts/
  workflow/
  execution/
  events/

tests/
  conformance/
  recovery/
  adapters/
```

The control plane targets [Java](../adr/0019-java-control-plane.md). The package layout, framework and build tool remain open.
