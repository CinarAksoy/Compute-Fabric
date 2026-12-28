# ADR 003 - Owner-idle admission and one-GPU placement

**Decision.** Keep default CPU admission compatible with the existing Worker. The owner can opt in with `FABRIC_IDLE_ONLY=true`. The idle threshold is configurable (default five minutes, minimum one second), with a two-second recovery cooldown following activity, an invalid sample, or confirmed owner-priority cleanup. Both conditions must hold. A fresh continuous observation interval is required on Worker startup or after an observation gap exceeding 500 ms. The Worker reserves one CPU core (when more than one is available), 512 MiB RAM in idle-only mode, and 256 MiB free VRAM for GPU work. GPU execution requires the opt-in idle policy and a separately installed trusted GPU demo executable.

Windows activity comes from elapsed time since the last input in the Worker's active console session. No input contents are collected. Require the process session to be the active console session, an accessible default input desktop and exactly one active interactive user session. Block admission for remote/disconnected sessions, lock/secure desktops, fast user switching, other interactive sessions, unavailable or stale samples, and observation gaps such as sleep/resume. A manual `worker stop` marker blocks until explicit `worker start`; automatic idle recovery never removes it.

| Local state | Admission | Existing running work |
| --- | --- | --- |
| Policy disabled | Existing CPU rules | Existing authority and timeout guards |
| Active / cooldown / insufficient idle | Block | Request immediate process-tree termination |
| Valid, continuously idle | Eligible when connected and resources match | Continue within valid lease |
| Unknown, locked, multiple users, disconnected session | Block | Terminate |
| Controller disconnected | Block | Enforce local activity and last valid lease deadline independently |
| Manual stop / uncertain cleanup | Block | Terminate or remain blocked until confirmed cleanup |

The activity sampler runs every 100 ms independently of heartbeat, GPU discovery, and RPC calls. A stale signal blocks within 500 ms. Launch is rechecked both before creation and before resuming the suspended process. Before attempted creation, a policy rejection is a confirmed decline. After creation, the Worker kills the job tree immediately, confirms exit, and reports `LOCAL_STOP` if reconciliation permits. No graceful execution extension is granted. The existing four-second bounded cleanup check is a confirmation grace period, and lease safety/timeout can stop work earlier. Uncertain exit follows expiry rather than a fabricated result. Retry policy is unchanged. Fresh idle observation begins again after an owner-priority cleanup.

Versioned GPU capabilities and requirements extend v1 additively. One GPU is selected per attempt, deterministically by stable NVIDIA UUID; the selection is stored with the attempt and never changes during replay. GPU capacity is sampled independently; the Controller ages samples from the database heartbeat time and a Worker refreshes the selected GPU before attempting creation. CPU work uses the existing normalized bytes when GPU requirements are absent. GPU jobs require an explicitly versioned capability and trusted command. The Worker never substitutes a device or falls back to CPU for a GPU assignment. A legacy Worker remains eligible only for CPU jobs. A GPU-aware Controller is deployed before advertising GPU capabilities; rollback across the storage migration requires restoring a compatible backup or an explicit migration plan.
