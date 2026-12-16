# GPU journal witness deployment

The [service](../examples/gpu_witness.cpp) holds one journal floor per process. Run it under a dedicated account on a different Linux host with independent power and durable storage. Restrict the listener to the authorized writer network. A local process on loopback exercises the protocol but shares the GPU host's failure domain.

## Build from Edge

```sh
cmake -S . -B build-witness -DCMAKE_BUILD_TYPE=Release -DANDORMU_EDGE_WITNESS=ON
cmake --build build-witness --parallel
(cd build-witness && ctest --output-on-failure -R 'witness|gpu_power')
```

Use OpenSSL 3 development files. Tests also use Python 3.8 or newer and the openssl command. A service-only installation can set BUILD_TESTING to OFF and build the edge_gpu_witness target. It needs no CUDA driver.

The [service harness](../tests/witness_service.py) creates short-lived test credentials and kills only its own service processes. [witness_recovery](../tests/witness_recovery.cpp) stops the service at submission and simulates a GPU host reboot. Build with both ANDORMU_EDGE_CUDA and ANDORMU_EDGE_WITNESS enabled to run [cuda_witness](../tests/cuda_ipc.cpp) on a real GPU. It checks the final externally witnessed revision and digest after cross-process recovery.

## Trusted inputs

* Provision a dedicated empty mode 0700 directory and persist its parent before provisioning the ledger. Keep the directory private throughout its life. Exclude competing writers, backups restored in place, replicas and cloned identities.
* Supply a trusted manifest file with nine whitespace-separated fields in this order. Use unsigned decimal integers. The first six are the original PoolId. The plan digest is the original Grant digest. Volume identifies the **witness** storage profile, with zero selecting an unguarded volume for development. The lane is a single token of up to 255 bytes.

```text
session master_boot epoch version allocation generation plan_digest volume lane
```

* Use separate client and server identities scoped to this journal. Each endpoint needs a PEM CA bundle, its own PEM certificate chain, a matching private key readable only by that account, and the peer's pinned PEM leaf certificate. The service reads keys without an interactive password prompt. Use valid chains with appropriate TLS purposes and a server IP subject alternative name matching the numeric IPv4 endpoint. Check the clocks. Replace revoked credentials and pins under a fenced maintenance procedure. The client key grants authority to advance this scope, including recovery. Protect it from workers and other lanes.
* Record the witness host's Linux boot ID, latest complete GpuWitnessFloor and authorized GPU boot independently for witness disaster recovery. A lost or stale checkpoint can require manual reconciliation. Never recover a lost witness by provisioning an empty ledger under the old identity.

## Operations on the witness host

The arguments below name independently supplied values. Run provision once, then serve in the foreground under supervision. Use a specific interface and fixed port in deployment. A zero port selects an ephemeral port for tests. The service writes `ready PORT` when listening. Recovery requires the configured authorized boot and a revision at or above MIN_REV. Use zero for an empty ledger.

```text
edge_gpu_witness provision DIR MANIFEST GPU_BOOT
edge_gpu_witness serve DIR MANIFEST AUTHORIZED_GPU_BOOT MIN_REV IP PORT TIMEOUT_MS CA CERT KEY CLIENT_CERT
```

Only queries and receipt submissions travel over TLS. The service serializes requests, terminates on storage failure and closes an invalid connection without acknowledging. It never falls back to plaintext. Each request opens a new TLS 1.3 connection with mutual verification and both pins. A frame has a two-byte big-endian length and at most 1024 payload bytes. The success response echoes the complete versioned request including a random 128-bit nonce and returns the committed floor. The ledger syncs both file and directory before success. The timeout in milliseconds is between 1 and 60000. Each peer uses an absolute monotonic deadline for its network calls. A blocked filesystem call or a scheduling delay can still stall the service. The client times out independently. Treat any timeout as an unknown result.

Every save is read back. The service also checks the current file against the last committed bytes before granting an update, retry, query or boot approval. A missing or changed image stops that instance. Preserve the evidence, fence the writer and investigate before recovering against the independent floor. Readback can hit the page cache. Use a separate physical power-cut trial to check durability.

## Check the remote floor

From the authorized client host, run a read-only request with the same scope and credentials used by the Master.

```text
edge_gpu_witness query MANIFEST IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT
```

On success the command prints `authorized_boot`, `revision`, `image_digest` and `boot` as a single line of key-value pairs. A nonzero exit means no usable response. A successful revision of zero means the witness has yet to accept its first receipt. During a boot transition, `boot` identifies the last writer and `authorized_boot` identifies its approved successor. This query authenticates the peer and binds the journal scope. Check the service host's local volume configuration and boot ID separately.

Retain each checkpoint with its original manifest and independently obtained witness-host boot ID. A query only observes one instant. Freeze writers for planned handoff and refresh the checkpoint after a boot approval or revision change. For crash recovery require the retained evidence to agree with the exact surviving state.

## Measure journal and witness latency

Use a separate account, credential pair, private directories and listener for each lab scope. The [trial](../examples/witness_trial.cpp) exercises the real scheduler, pool, Linux journal and TLS witness. Its scripted backend returns immediate completion. It issues no CUDA calls. Use the hardware tests separately to measure driver and device costs.

1. On each host inspect the intended directory with `edge_storage_probe inspect DIR`. Use its volume ID on that host. Zero selects unguarded development storage. The service host and GPU host may have different volume IDs.
2. Choose a fresh positive trial ID, a command count from 1 to 4096 and a period from 2 to 60000000 microseconds. Generate and retain the trial manifest on the witness host. Use its normal provision and serve commands with the GPU host's independently obtained boot ID and an empty initial ledger. Use the same ID, count, period and build on both hosts.
3. On the GPU host use a fresh private local directory with a durable parent and the client credentials. Supply a per-operation budget in microseconds. Zero disables this additional limit for measurement. The schedule, occupancy and network deadlines remain enforced.

```text
edge_gpu_witness trial-manifest ID COUNT PERIOD_US WITNESS_VOLUME
edge_gpu_witness trial DIR ID COUNT PERIOD_US LOCAL_VOLUME BUDGET_US IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT
```

The client requires the correct scope, an empty ledger and approval of this kernel boot before provisioning. Timing starts separately for each operation. The cycle runs from planned release through return of the producer's buffer, including wakeup delay, acquisition, acceptance, submission and completion. Each command reserves half the period for device occupancy, rounded down. Submission includes both intent and submitted receipts. A missed grant, excessive occupancy, late cycle, bad receipt, failed readback or exceeded budget causes a nonzero exit. Budgets are checked after each operation and cannot interrupt a blocked filesystem call.

On success retain the output with the manifest, both volume inspections and load conditions. Compare the final digest with the authenticated query after restarting the service. Expect one provision receipt plus six revisions per command. The trial reopens the local journal and checks every completion, the final digest and an empty inventory. A failed trial may have written durable records. Preserve both directories and use a fresh scope for the next run. A successful sample only covers the specified conditions.

## Master and recovery authority

Link andormu_edge_witness. Construct the [client](../include/andormu/edge/gpu_witness_client.hpp) in the journal-owning process after forking. Use an independently pinned scope and endpoint. Fail closed if construction, query or provisioning fails. For a fresh scope check that the authorized boot equals the local kernel boot ID and the revision is zero. Retain the trusted grant manifest separately.

```cpp
auto client = GpuWitnessClient::create({spec.id, lane, grants.front().digest}, endpoint);
if (!client) return false;
auto floor = client->query();
if (!floor || floor->revision || floor->authorized_boot != gpu_boot) return false;
return GpuRecovery::provision(directory, scheduler, lane, pool, volume, client->callback());
```

For same-boot recovery, require a positive queried revision and the correct GPU boot. Supply the revision and callback to GpuRecovery::recover. Keep the same callback in GpuJournalSource for cold recovery. Record fresh floors after each change. The service checks progression and equality of receipt fields. The journal checksum detects accidental changes. Trusted writers, protected storage, device exclusion and the original grants are still required.

## GPU host reboot

Fence the old writer. Verify the historical journal and original boot against independent inventory. If the old image leads the positive floor by exactly one revision, set source.witness to the client callback and call `GpuRecovery::confirm_after_power_loss(source, previous_boot)` while the prior boot is still authorized. This rechecks the journal under a shared lock and submits only that receipt. Query again and refresh source.minimum_revision. Require agreement on the complete last receipt. Halt on a larger gap, rollback or ambiguity. Stop the service, authorize against the exact last revision and digest, then serve with the new authorized boot.

```text
edge_gpu_witness authorize DIR MANIFEST GPU_BOOT REV DIGEST NEXT_GPU_BOOT
```

The original receipt remains retryable during handoff. Only the approved boot can advance it. Require independent device verification in recover_after_power_loss. After a lost migration reply, query again and use resume_after_power_loss with the original target and transition floor. Approval alone cannot release any device or holder.

Before device verification the client queries the authenticated floor and checks both the historical receipt and authorization for the current kernel boot. Custom callbacks must enforce GpuJournalReceipt::required_boot on every request, including duplicate receipts. When required_boot differs from the receipt boot, only an exact read-only match can succeed. Keep the old writer fenced and the approval stable throughout the transition.

### A second GPU outage during handoff

Suppose A wrote the last receipt and B received approval. The GPU host then rebooted into C. Fence both old writers, stop all recovery attempts and query the witness. Check the surviving image with inspect_after_power_loss using independently retained boot identities, original grants, target reservations and storage evidence.

* If B wrote a valid successor, reconcile it under B's authorization first. Confirm a missing acknowledgement with confirm_after_power_loss. Use the normal authorization procedure from B to C.
* Only if the surviving image is still the exact confirmed A receipt, and B has no successor, may the local authority replace B's unused approval. Stop the service. Supply B, the exact revision and digest from A, A's identity and the fresh C identity in that order. Keep the scope closed if the evidence is ambiguous.

```text
edge_gpu_witness replace-pending DIR MANIFEST UNUSED_GPU_BOOT REV DIGEST LAST_GPU_BOOT NEXT_GPU_BOOT
```

The command checks the witness checkpoint. It cannot inspect the other host's disk or prove physical exclusion. It atomically retires B and approves C without advancing the receipt. Restart serving with C and query again before migration. After an interrupted replacement verify the surviving approval against the independent handoff record. Reserve a fresh target beyond every prior reservation and verify exclusion again.

GWL v2 records abandoned approvals. Older binaries refuse these images. Scopes without abandoned approvals retain GWL v1. Both formats allow at most 128 unique GPU boot identities per scope, including abandoned approvals. Exhaustion blocks further boot changes.

## Witness host reboot

Stop serving. Check the old witness boot and exact complete checkpoint against independent records. Rebind locally, then serve with the retained authorized boot and revision. The last GPU boot and authorized GPU boot can differ during handoff.

```text
edge_gpu_witness rebind DIR MANIFEST AUTHORIZED_GPU_BOOT REV DIGEST LAST_GPU_BOOT OLD_WITNESS_BOOT
```

If the witness store itself is lost or its contents are uncertain, quarantine the scope. The reference has no consensus or automatic failover. Record the [target qualification evidence](GPU_COLD_RECOVERY.md) before approving deployment.
