# ADR-0004 — GPU reconciliation after a Linux reboot

**Status** Implemented in the Linux reference. Target qualification remains open.

## Context

GPU submission can reach the driver before the Master sees a result. A Linux reboot changes the meaning of a PID and the origin of monotonic time. A prior importer may have recorded unmapping just before the Master lost power. A second outage can interrupt recovery after some journals have moved to the new boot.

## Decision

Treat the last complete, checksummed GPU journal as evidence of the original run. Require the externally retained boot ID, pool geometry, original ordered grants and positive revision floor. Match a supplied importer proof against the original boot, nonce, identities and exact retirement frame. The [inspection API](../include/andormu/edge/gpu_recovery.hpp) leaves both directories unchanged.

Before migration, require an independent supervisor to verify the entire device domain on this boot. Record a fresh target and higher epoch with the retired device inventory in one atomic replacement. Preserve the original time coordinates and retain business holders until separately verified. Never resubmit a command, restore an old capability, infer a payload or manufacture a completion.

Use the [GPU-aware arbiter](../include/andormu/edge/arbiter.hpp) with the complete external lane inventory. Reopen every migrated record under exclusive lock. Require the common target, transition floor and an empty inventory. Hold the locks through verification and persistence of the target restriction. Installation and the epoch decision still govern activation.

## Consequences

Each directory commits independently. Recovery can stop safely between replacements. After a further power loss, use the independently witnessed boot of each surviving image, verify exclusion again and advance beyond every reserved target. Uncertain storage, missing authority, wrong scope or missing device evidence keeps the domain closed.

The controlled profile binds records to the [qualified storage volume](../docs/PLATFORM.zh-CN.md). Directory locks and checksums assume trusted writers. A storage trial cannot discover an omitted GPU lane or recover a lost external revision floor. Full-image serialization, storage profile checks and synchronous writes need measured deployment budgets. See the [qualification checklist](../review/GPU_COLD_RECOVERY.md).
