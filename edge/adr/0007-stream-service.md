# 0007 · Recover a supervised stateful stream from a confirmed cut

Accepted for a dedicated Linux supervisor on the same boot, using the trusted local CPU stream store.

The service runs the SDK's existing checkpointing path in a private Master group. Each drained commit produces a sequenced receipt over a private socket with kernel sender credentials. The supervisor tracks the original clock, window boundary, run identity and task count with bounded memory. Application code supplies factories, serialization and any external reconciliation. The service never interprets application schemas.

A replacement requires all of the following.

1. An unexpected SIGKILL after an intermediate commit in the current attempt, with restart budget left. The service must observe a normal terminal message and exit for successful completion.
2. Complete reclamation of the previous group. The supervisor retains the waitable leader through the last group signal, reaps only that group and checks for remaining children. Progress timeouts force cleanup and terminate the call.
3. The durable record agrees with the last receipt and its next boundary remains in the future. A new Master, session and epoch must match the reserved identity range. The replacement reacquires the lease and checks the expected recovery point again before reconciliation and restore.

The receipt can only narrow recovery. A lost receipt, an in-flight marker or an ambiguous write never authorizes fallback to an older window. Any business effects require independent fencing and reconciliation. Supervisor loss requires a fresh explicit adoption decision. The service does not persist a cross-invocation retry budget.

The [SDK contract](../docs/STREAM_SERVICE.zh-CN.md) and [standalone tests](../tests/stream_service.cpp) are independent of application deployments. Pre-armed standby promotion, system reboot and GPU recovery remain separate protocols.

## Optional independent manager

With StreamGuard, the caller remains outside the replaceable supervisor. It owns no other children, reserves the next identity and cumulative budget in a separate exclusive durable store before every fork, and validates authenticated relayed receipts. The Master must obtain observer approval before sending progress and waits for the relay before proceeding. Each substitution consumes one shared credit and replaces the supervisor and Master together.

A supervisor SIGKILL is eligible only after its manager reaps the complete descendant tree. No stored PID is used for later fencing. A veto, an unconfirmed or expired cut, storage damage, an intentional timeout kill and a missing terminal exit cannot authorize success. The original explicit adoption rule continues to apply to loss of the outermost manager. Its per-launch reservation is insufficient evidence for unattended cross-invocation recovery.
