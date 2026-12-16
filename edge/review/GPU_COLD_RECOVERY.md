# GPU cold recovery qualification

**Release status** Host reference only. Target evidence is pending.

## Evidence to retain outside the target

Keep the build revision, board identity, GPU and storage firmware, kernel and driver versions, device topology, controller settings, partition identity, workload and operating conditions. Capture each trusted run, pool, ordered grant list, original boot ID, latest acknowledged journal revision, reserved targets and arbiter floor. Record storage trial receipts separately. The files under test cannot provide their own rollback protection.

## Repeatable host checks

Run the [build and CTest matrix](../README.md) for Release, address and undefined behavior sanitizers, and CUDA. Include `gpu_recovery`, `gpu_crash`, `gpu_power`, `power`, `storage`, `admission`, `fault_campaign`, `cuda_durable` and `cuda_durable_power`. Check the verbose output from `gpu_power` to establish whether the live storage profile ran. An unsupported profile leaves the volume check unqualified.

Run the seeded campaign with a recorded seed and round count. Require zero replay, early device release, lost business holders, wrong-target admissions and acceptance of corrupted records. Inspect the first failure with the original seed. The host tests change boot metadata on closed test fixtures. They never reboot a machine or reset a device.

Enable [the independent service](GPU_WITNESS.md) and run `ctest -V -R witness` in the build directory. Record the storage profile printed by witness_profile. The unguarded fallback exercises the network and ledger only. Check that exactly one of two conflicting first receipts succeeds. Retain the save, duplicate and query latencies, then repeat with the deployed network and storage under contention.

Run `witness_supervision` to revoke the permit at each handoff and check the linked state deadline. With the CUDA backend and TLS enabled, run `cuda_witness_revoke` to hold back the submission acknowledgement until the CPU worker exits. Check that both pins stay quarantined through importer drain, the diagnostic reader returns separately and the replacement verifies the final revision and digest.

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

### Witness observations

One Release run of [witness_profile](../tests/witness_profile.cpp) on the inspected ext4 and direct PCIe NVMe volume used separate processes on loopback. Each sample includes a fresh mutually authenticated TLS connection and witness readback. Saves also include profile validation and durable replacement. The GPU host's own journal write, remote network delays and device operations are excluded.

| Operation | Samples | Median (µs) | Maximum (µs) |
|---|---:|---:|---:|
| New receipt | 64 | 9,419.5 | 10,905 |
| Exact retry | 64 | 6,733 | 7,538 |
| Floor query | 64 | 6,360.5 | 7,185 |

During the full test matrix, a second Release sample of 64 saves reached 13,521 µs. The CUDA run verified the final receipt and local digest at revision 18. The Release fault campaign with seed 43129 completed 10 rounds, including 250 witness interruptions or disk-full cases among 1,000 injected faults and 10,240 buffer reclamations.

After adding abandoned approvals and witness-host rebind interruptions, the same seed completed 10 rounds of the expanded campaign. It checked 1,250 injected faults including 500 witness cases and 10,240 buffer reclamations. The linked publication cases raised the total to 1,500 injected faults for 10 rounds with seed 43129. That Release run covered 250 interruptions during staging, withdrawal or return and checked 10,240 slot reclamations. These process exits and simulated storage failures leave physical power-loss acceptance open.

In the local CUDA run, `cuda_witness_revoke` held back the successful submission acknowledgement inside the callback until the Master observed CPU worker loss. The broker reported Unknown with both slots quarantined. After importer drain and broker exit, the replacement matched the loopback TLS witness at revision 18. The test controls the point of revocation. It gives no bound on network or device latency.

These measurements cannot establish a worst-case bound. Count every synchronous receipt on the critical path when checking the target budget. The loopback test shares a power domain. Off-host credentials, independent power interruption and a dedicated reset-capable GPU still need target evidence.

### Combined journal and witness timing

One Release [trial](GPU_WITNESS.md#measure-journal-and-witness-latency) ran eight scripted commands at 500 ms intervals with both directories bound to the inspected host volume. The local journal and loopback service agreed at revision 49 after reopening. The longest observed release-to-return cycle took 77,245 µs. The longest submission took 24,519 µs including two durable acknowledgements. A separate two-microsecond schedule expired before device handoff. These are host observations with an immediate scripted completion. Repeat the procedure on separate hosts at the target period and budget.
