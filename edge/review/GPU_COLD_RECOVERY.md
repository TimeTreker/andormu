# GPU cold recovery qualification

**Release status** Host reference only. Target evidence is pending.

## Evidence to retain outside the target

Keep the build revision, board identity, GPU and storage firmware, kernel and driver versions, device topology, controller settings, partition identity, workload and operating conditions. Capture each trusted run, pool, ordered grant list, original boot ID, latest acknowledged journal revision, reserved targets and arbiter floor. Record storage trial receipts separately. The files under test cannot provide their own rollback protection.

## Repeatable host checks

Run the [build and CTest matrix](../README.md) for Release, address and undefined behavior sanitizers, and CUDA. Include `gpu_recovery`, `gpu_crash`, `gpu_power`, `power`, `storage`, `admission`, `fault_campaign`, `cuda_durable` and `cuda_durable_power`. Check the verbose output from `gpu_power` to establish whether the live storage profile ran. An unsupported profile leaves the volume check unqualified.

Run the seeded campaign with a recorded seed and round count. Require zero replay, early device release, lost business holders, wrong-target admissions and acceptance of corrupted records. Inspect the first failure with the original seed. The host tests change boot metadata on closed test fixtures. They never reboot a machine or reset a device.

## Target acceptance evidence

| Area | Required observation | Hold release if |
|---|---|---|
| Storage | Independent witness and [physical storage trial](../docs/PLATFORM.zh-CN.md) at maximum configured image size under the intended workload | Missing receipt, stale volume, invalid checksum or an acknowledged revision disappears |
| Revision witness | Disconnect the independently deployed witness before and after durable acknowledgement of submission intent. Verify that the device sees no unacknowledged submission and reopening handles the exact duplicate. | Lost external floor, acknowledgement before persistence, unauthenticated writer or unbounded round trip |
| Interrupted recovery | Lab records for power interruption at handoff, migration, reader return and authority persistence, including a second interruption during recovery | Any partial image is promoted, a prior target is reused or an unverified hold disappears |
| Device | Independent evidence for the exact endpoint, exclusive control, termination of outstanding access and invalidation of old mappings through handoff | Any submitter, mapping, peer access or reset scope is uncertain |
| State | Verified final checkpoint or separately approved reset seeds for every partition | Unsealed state is inherited, an old PID or token is reused, or any output is replayed |
| Timing | Measured save, readback, supervision, driver and recovery latencies under target pressure and approved upper bounds for the deployment | A required bound is absent or exceeds the declared lease, recovery or availability budget |
| Authority | Restored per-lane inventory matches the independently provisioned set, all holders are retired and only the approved target reaches Commit | A missing journal, competing target, lost reply or failed verification opens admission |

The platform owner must review the captured evidence against the deployment requirements. The reference tests and an eligible storage profile alone cannot qualify a production target.

## Development host observations

The Linux development host passed the read-only ext4 and direct PCIe NVMe inspection. The guarded journal test exercised that volume. One Release run of `edge_storage_probe run` used fresh temporary directories with readback after each save. These are observed maxima for the storage primitive. They exclude the application journal encoder, external witness round trip and recovery logic.

| Image | Saves checked | Longest observed save |
|---|---:|---:|
| 4 KiB | 32 | 1.595 ms |
| 64 KiB | 32 | 2.176 ms |
| 1 MiB | 12 | 11.415 ms |
| 8 MiB | 6 | 84.974 ms |

The read-only GPU probe rejected the boot display. Its IOMMU group also contained a second PCI function. This host cannot qualify the dedicated-device reset path in that configuration. No driver change, physical reset, reboot or physical power interruption was performed.
