# Andormu Edge design review

**Status** Open. [Audit findings](AUDIT.zh-CN.md) · [Design](../docs/DESIGN.zh-CN.md) · [Traces](../docs/TRACES.zh-CN.md) · [Review calculations](CHECKS.md)

This is a verification plan. No target measurements are recorded here. The trace IDs identify scenarios in the worked examples. The small enumerations check selected reasoning only.

## Protocol checks

| Traces | Inject or vary | Reject the implementation if |
|---|---|---|
| T1–T3 | Same-tick delivery and seal in both orders, a late wakeup, session start and the next 100 ms boundary | A sealed input changes, a negative index wraps, or an arrival at or after the receiver cutoff is accepted |
| G1–G2 | Pause after acceptance, race cancel with submit, fork a predecessor, crash during a driver call, extend occupancy across expiry | A grant starts twice, a revoked command reaches the device, or the successor can start without a matching release |
| PATCH1 | Lose a commit or abort at each participant, restart the decision owner and replay an old plan | Timeout reopens conflicting work, two decisions exist for one key, or the old plan overlaps the new reservation |
| PATCH2 | Change a read-set version during planning and move arrival across the cutoff with a fixed visibility time | A stale patch activates, a dirty region disappears, or timing propagation misses the violation |
| R1–R2 | Receive a consumer first, overflow the replay window, duplicate a release under a new sequence, fill the receipt queue | The global view hides a gap, completion blocks on delivery, or resources are freed twice |
| M1–M2 | Query before recording, omit a child stream, replay an old fence or duplicate a reader return, lose the exporter | A slot is reused with any unresolved reader, mapping, diagnostic hold or device access |
| S1 | Race two state writers and crash on either side of publication | Readers see a torn manifest, a stale state parent wins, or an independent missing delivery rolls back a committed state |
| F1–F2 | Pause the planner, lose the arbiter, isolate only some submission paths, delay first usable output | A standby self-promotes, accepts old output or treats residual grant time as guaranteed service |

## Target measurements

| Decision | Required evidence |
|---|---|
| Admit a base plan | Bound CPU wakeup, lock blocking, interrupts, device submission, transfer, release and protected reservations. Verify outstanding work, state and pool capacity across the repeating boundary. |
| Permit same-device takeover | Show exclusion of every former submitter and publisher, including a paused process that resumes. Measure drain or controlled reset and recovery to first valid output. Document the independent response when exclusion fails. |
| Set queue and memory limits | Measure peak live references, completion slots, recovery traffic and the behavior at capacity. Verify that diagnostics cannot starve execution. |
| Enable rolling repair | Compare static and rolling plans using the same releases, interference and thermal conditions. Report deadline misses, longest miss streak, input age, planning CPU, patch rejection rate and worst dispatch delay. |

Attach platform and software revisions, graph and plan digests, clock source and uncertainty, workload, limits, raw evidence and violations. Keep simulated results separate from device measurements. A missing bound remains open.

## Second review and implementation scope

See [implementation sequence](../docs/IMPLEMENTATION.zh-CN.md) and [additional traces](../docs/TRACES.zh-CN.md). The host can exercise G3, T4, T5 and I1. The offline budget check covers F1, F3 and M3. L1 still requires the dispatcher. Measure interference under the same clock, shape and thermal profile used for admission. A finite trace cannot establish cyclic schedulability.

## Host regression inventory

Run the commands in the [project README](../README.md). The tests use explicit checks that remain enabled in Release builds.

| CTest name | Evidence | Exclusions |
|---|---|---|
| contracts | Group rejection and timing boundaries. All 24 orders of two cancellations, an earlier completion and a later start attempt | Single writer, no actual driver race |
| modes | F1 service gap and response bounds, F3 retained receipts, M3 coexistence peaks and 200 comparisons with direct counting | Supplied demand and timing evidence, no automatic activation |
| state | S1 parent versions, linked publication, sequential admission, replay after release, expiry, isolation and clock rollback | Single writer on the GPU Exec thread, in-memory history only |
| transition | F2 inherited and reset state, reader and device drain, per-role installation, lost or late decisions, exact activation tick, old-command replay | One controlled lane, injected arbiter and logical clock |
| arbiter | Independent Linux decision process, exact request and reply checks, veto, lost reply after commit, stale successor and duplicate request | One volatile authority, preinstalled policy, no host crash recovery |
| durable | F2 supervisor replacement after a lost reply, Abort, writer exclusion, clock rollback, write failure, damaged image and independent floors | Trusted local storage and one kernel boot. Who preserves the external floor after disk loss? |
| durable I/O faults | Short writes, EINTR, ENOSPC and injected file sync, rename and directory sync errors. Read-only inspection leaves staging evidence intact | Static Linux builds inject syscall failures. Which generation survives a real cut after replacement? |
| fault_campaign | 25 CPU, 25 GPU, 25 cold recovery and 25 witness faults, including second-boot migration, holder returns, the arbiter write and independent boot authorization | Seeded host tests. How long can the target sustain this workload without buffer leaks, missed deadlines or storage degradation? |
| storage | Direct NVMe, active ext4 journal and barriers, timed EDG replacement, witness loss, volume mismatch, exact floor or one intact successor | Who persists the last receipt outside the failure domain? Repeat physical cut and latency trials with the deployed firmware and load |
| power | F2 prior-boot images, old requester rejection, cold target restriction through Abort and restart, interrupted atomic replacement, repeated boot changes | Simulated boot epochs and process cuts. Validate actual power removal, cache flushes and independent authority floors on the deployment host |
| checkpoint | F2 process exit after drain, inherited state and a single durable activation request, pending reader, unknown device, lost decision and replay refusal | Final state only. How does the platform prove exclusion if the process dies before retirement? |
| compiler | Fixed GPU ordering, combined cycles, invalid IDs, ports, clocks, negative slack, overflow and age | No order search, arbitrary period proof or device profile validation |
| simulator | Tie ordering, failed dependencies, cancellation, overrun, late completion and invalid injections | Virtual times and unconditional simulated completion |
| multirate | 48 manual and generated instances, 30 control ticks and 100 seeded declaration and cost perturbations. One missed trajectory invalidates exactly ten ticks | Fixed data bindings and one finite horizon. No implicit fallback |
| periodic | Half-open releases, limits, a seeded feedback edge, a busy lane and a resumed window | Supplied boundary facts, integer periods only |
| validator | Corrupted plan candidates and 100 generated DAGs with 30 tasks each | A finite graph and its declared input versions only |
| cpu | Real callbacks under manual time, missing imports, stale input, exceptions, lane overrun, cancellation and stop with work in flight | Cooperative shutdown, no recovery from hung code |
| cpu_parallel | Two real workers meet at a barrier, then merge immutable values and compare input identities against simulation | No hardware affinity or jitter bound |
| runtime | Linux process barrier, CPU progress against replay, duplicate receipts, failed input lineage, socket backpressure, stall, disconnect and ordered stop | Preinstalled slices, no cross-process data or shared accelerator |
| cpu_parallel + recovery | Stop during an idle reservation gap, cancel unissued work, preserve in-flight completion and evidence of drain without a stop acknowledgment | What scheduling and journal latency can delay observation of a lost control channel? |
| supervision | Independent worker deadlines, expiring renewals, silent peers, changed guard state, stale answers and failed final verification despite intact history | Scripted guard. Can the target renew under worst-case load and meet the required stop deadline with blocked I/O? |
| supervision with GPU grants | Block before activation, reject mismatched permits, cancel queued and unused grants across lanes, retain one unconfirmed submission and its device pin | Process-local permit. How often does the device owner check while idle? Who supplies the separate drain evidence? |
| supervision across fork | A child sees activation, deadline extension, worker timeout and normal shutdown through the read-only GPU watch. Its inherited local permit stays revoked. | Linux fork with a sealed shared page and lock-free atomic deadline. Abrupt process exit also requires checking the peer channel. |
| gpu_supervision | Suspend a live importer with a queued launch. Revoke with the socket open, disconnect, or renew past the packet deadline. Only a fresh authorized command reaches the scripted backend. Check exact retirement and reject protocol downgrade. | The last admission check precedes the backend call. Measure scheduling delays and driver stalls separately from drain time. |
| gpu_recovery | Reject direct scheduler handoff and completion on a journaled lane. Exit inside enqueue, before or after handoff, and after completion. Reopen against the exact grant list and floor. Check access serials, retained readers and verified retirement. | Trusted same-boot storage and independent exclusion evidence. Does the target budget cover full-image synchronization? |
| gpu_crash | Exit the supervised Master while a process test double holds a device fence. Require the exact importer proof after unmap. Reject stale challenges, damaged records, lost workers and failed unmaps. | Separate private directories and trusted writers. How does the platform preserve allocation lifetime or isolate the domain on exporter loss? |
| GPU history across boots | Simulate an earlier boot on both journals. Read with shared locks, keep staging files intact and reject a mixed-boot receipt, stale floor or mismatched manifest. | How does the independent witness preserve the original boot, grant list and acknowledged revision through loss of the host? |
| gpu_power | Verify a fresh target and whole-device exclusion, retain queued and diagnostic holds, reopen only the committed migration and advance past a second simulated reboot. | What platform evidence proves drain, invalidation and exclusive control on this boot? A reboot or a prior receipt alone is insufficient. |
| GPU arbitration | Hold the complete declared set of migrated lane journals through the arbiter write. Reject a missing lane file, outstanding reader, duplicate identity, lock conflict or wrong target. Test a second outage before the authority update. | The supervisor must independently know every deployed lane and the boot and revision of each committed image. |
| GPU journal volume | Bind the actual journal, importer and authority directories to a witnessed volume. Check the live storage profile and simulate a prior trial receipt on eligible hosts. | Measure full-image save time and storage checks under target load. Preserve physical power-cut reports and independent floors outside the device. |
| GPU revision witness | Refuse a submission receipt or lose its reply. Keep the backend untouched. Recover at most one local revision ahead, reject conflicting duplicates and retry a migration acknowledgement without repeating device actions. | Verify the independent service under target load, including power loss and witness storage delays. |
| [Witness service](GPU_WITNESS.md) | Use pinned mutual TLS on loopback. Reject invalid frames and unapproved credentials, drop a reply, kill and reopen the service, approve a GPU boot and time out a stalled handshake. | How are production pins rotated and network and storage delays accounted for in leases? |
| Witnessed GPU recovery | Stop the service between acceptance and submission. Require zero backend calls and reconcile the one outstanding local revision. On CUDA, lose the writer during remote work, query the service from the replacement and check the final digest after reader return. | Do independent host failures preserve the same floor under load, including when the witness loses power during migration? |
| Boot authorization before device action | Attempt migration before confirming a historical successor and again before approving the destination boot. Check that neither attempt invokes the device verifier, advances the witness or replaces the historical image. | Does every custom witness enforce the requested authorized boot on duplicates and keep historical checks read-only? |
| Live witness integrity and timing | Replace the live image with an older checksummed record. Require service failure even on a duplicate. Race competing receipts and measure authenticated saves, retries and queries on the build volume. | Can the deployment retain its independent floor and meet the per-operation budget through contention and storage stalls? |
| Witness operator commands | Query the empty floor and a pending boot change. Simulate a witness-host reboot, reject wrong or repeated rebind requests, then verify that the authorized successor can advance. | How will operators retain the exact checkpoint and host boot identity outside the failed store? |
| GPU witness ledger | Pin a single scope and authorize a different GPU boot against the exact floor. Rebind the witness host after a simulated reboot with a pending authorization. Reject stale writers and corrupt storage. | Who retains the witness checkpoint and the authorized GPU boot independently? How is a second writer excluded through handoff? |
| ipc + recovery | Bind all four startup messages to the qualified volume and verify the worker's open receipt directory before dispatch. Reject downgrade and duplicate sequence with changed volume | Trusted single-host workers. Who prevents mount changes after activation? |
| admission | Exact slice set, storage trial capacity, changed evidence at Ready, stale or missing supervisor reply and unverified guard. The approval fixture starts and recovers a CPU worker | How does the independent supervisor retain physical exclusion until handoff? Which deployment policy approves the witness and save latency? |
| recovery | R2 synchronous activation and worker logs, Master loss mid-callback, worker exit, storage failure, mixed-boot rejection and historical CPU timing | Bounded finite prefixes on one host. Does measured flush latency fit the activation and dispatch budget? |
| reconciliation | R1 reordered CPU receipts, semantic duplicates, conflicting overlap, failed lineage and overflow requiring a new snapshot | Trusted post-Ready stream, bounded history, no dispatch or GPU release |
| global | Static grant tails, G1–G3, stale and conflicting grants, clock rollback, concurrent submit versus cancel or lane seal | Injected clock and trusted submission path, no driver or takeover |
| gpu + global | F2 standby and closure of submission and publication, late completion, grant, mapping and holder inventories | Dedicated pool on one lane, no external exclusion proof |
| gpu | Immutable commands, local dependency evidence, event generations, late completion, failed recording, early teardown and unknown occupancy | Scripted backend and controlled clock |
| gpu_ipc | Linux credentials, ordered handoff, expiry, lost submit or completion, separate drain evidence, wrong delivery, managed child termination and unmap failure | Trusted processes, no automatic failover |
| cuda_isolation (Linux, opt-in) | Terminate the pinned importer during a stalled CUDA stream and keep the grant, mapping and device references quarantined | One supervised child. What platform evidence rules out other submitters and pending DMA? |
| gpu_ipc reset | Independent supervisor, post-exit challenge, missing or mismatched PCI address, wrong allocation, negative verification, changed reply and one-shot retirement | How does deployment prevent replacement at the same PCI address between allocation and verification? |
| pci_reset + power | Dedicated NVIDIA function, exclusive group, FLR-only policy, post-reset identity and PCIe state, denied cold start on missing inventory | Fixtures only. Does the approved firmware invalidate all old mappings on FLR? Who holds exclusion across driver handoff? |
| pool | M2, 24 release orders, layout overflow, duplicate deliveries, stale device reads, disconnect and quarantine | Single writer, external exclusion and drain evidence |
| cuda (opt-in) | PTX launches on two nonblocking streams, delayed child, checked output, bounded device buffers and private workspace reuse across generations | One active context and one submitter, no shared pool, takeover or timing bound |
| cuda_local_isolation (opt-in) | Revoke a local backend, check all streams after incomplete fence recording, destroy streams and retire the exact command without publishing | Controlled local streams only. A hung kernel or driver still needs platform recovery |
| cuda_ipc (Linux, opt-in) | Two CUDA contexts in separate processes, a single mapped device pool, five grant handoffs and two slot generations | One trusted importer on the same GPU, no forced revocation or takeover |
| cuda_retire (Linux, opt-in) | F2 command channel loss during a stalled CUDA stream, independent drain and unmap receipt, retained diagnostic reader | Cooperative shutdown only, no driver failure or hard latency bound |
| cuda_supervision (Linux, opt-in) | CPU worker exits during CUDA IPC, the Master revokes the permit, two slots remain pinned through a drain timeout, the importer later proves retirement | Real CUDA and reference Master. The importer remains cooperative. External guard checks are tested separately. |
| cuda_durable (Linux, opt-in) | Lose the exporter after a real CUDA unmap and before receipt consumption. Reconcile both accesses from disk, retain the diagnostic reader and reopen the committed result. | Allocation remains live through unmap. Earlier exporter loss with a live mapping is simulated in gpu_crash. |
| cuda_durable_power (Linux, opt-in) | Verify real CUDA proof bytes under a simulated prior boot, deny migration, then retire the exact two device accesses and reopen after reader return. | Boot identity and supervisor approval are fixtures. Physical device isolation and storage survival need separate target testing. |
| cuda_queued and cuda_completion (Linux, opt-in) | Revoke with a launch queued on a stopped importer, or between Done and scheduler confirmation. Verify zero remote passes in the first case and exact retirement without publication in both. | These are controlled interleavings. What are the target's worst-case scheduling and driver delays? |
| cuda_transition (Linux, opt-in) | S1 and F2 kernel result committed in epoch 7 and consumed in epoch 8, distinct device pools and a separate decision process | One GPU context, logical activation clock, no crash recovery |
| cuda_recovery (Linux, opt-in) | F2 CUDA process and context replacement after verified drain, new boot identities, durable state and supervisor records matching the same request | Cooperative retirement, logical activation tick, no forced device exclusion |
| cuda_power + checkpoint | Prior-boot state used only by the approved new session, all-partition reset when no final cut exists, single-use intent | Real CUDA kernels with simulated prior boot, host reset policy fixture. Who approves reset seeds? |
| ipc | Linux credentials, malformed and truncated packets, duplicates, conflicts, gaps, stale boots, full sockets and disconnects | Trusted peers, bounded in-memory sequence history |

The multi-rate fixture models a 3 ms input pass and a 33 ms serialized processing pass. This combines inference and postprocessing in a single reservation for the test. It does not measure their physical resource use.
