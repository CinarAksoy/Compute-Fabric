# Product design

Compute Fabric aims to let people use hardware they already own for remote compute without disrupting daily use. Its three planned capabilities are scheduling around the owner, recovering interrupted work, and giving agents controlled access to compute. Devices contribute execution slots to a shared queue. Each job still needs a compatible machine with sufficient local RAM and VRAM.

## Who it serves

| User | Typical work |
| --- | --- |
| Independent developer or student | Build, test, or analyze data on a home PC from a laptop |
| AI developer or researcher | Run inference, embeddings, training, or batch processing |
| Homelab or creative user | Render or process media on idle hardware |
| Small AI team | Share resources with permissions and cost controls |

## First daily-use workflow

The owner connects a home Windows GPU worker to a self-hosted Oracle controller, discovers devices from the CLI, and submits a Python batch job. The durable queue and logs let the owner follow progress. When the owner returns, the worker blocks new jobs and asks the running application to checkpoint. Once the GPU is available again, a new attempt resumes and produces an artifact. An eligible CPU job can be rescheduled to a Linux worker. The owner can stop local execution at any time.

The MVP should demonstrate a week of useful daily work. Building a new LLM, VPN protocol, container engine, or general Kubernetes replacement is outside the design. The first release excludes third-party hardware rental, general service hosting, and production database availability commitments.

## Agents and longer-running work

An agent on Oracle could discover a home GPU over MCP, submit a document-processing job, keep its job ID, and collect the resulting artifact. During an interruption it could wait or request another compatible worker. Classic jobs follow the same compute path without an AI integration.

The proposed agent layer gives each agent an identity and scopes for devices, job types, files, and tools. It supports persistent sessions and state, history, scoped delegation, and human approval for sensitive access, risky operations, or cost thresholds. Monitoring includes traces, duration, logs, errors, and token or cost data when available from an integration. Replay and evaluation use recorded inputs and outputs with live side effects disabled by default.

Claude Code, Codex, and custom Python or TypeScript agents are intended clients. Pivoris is a possible later hosting reference, subject to security, availability, and data requirements.

## User experience

Onboarding should take the owner from creating or selecting a controller through device naming, one-time enrollment, hardware discovery, and policy selection to a sample job with visible logs and results.

| Surface | What the owner can see or do |
| --- | --- |
| Overview and Devices | See queue and device health, inspect capabilities, enroll devices, set policies |
| Jobs | Submit work, follow logs, inspect duration and checkpoint history, pause, resume, or cancel |
| Agents and Approvals | Review identities, permissions, sessions, and pending approval requests |
| Services and Artifacts | Inspect private endpoints, health, outputs, and checkpoints |
| Policies and Analytics | Set hours, owner priority, power and temperature rules, and review utilization and costs |
| Desktop tray | See local status, pause work, trigger emergency stop, and adjust activity or gaming rules |
| Mobile, later | Receive notifications, approve requests, track jobs, and control devices |

Show available hours, productive compute hours, CPU/GPU time, completed jobs, interruptions, and progress preserved by checkpoints. When energy is estimated, label it and calculate kWh as average watts × run hours / 1,000. Use the owner's tariff. A savings estimate needs a comparable resource, an actual alternative price, and a reason to believe the owner would have rented it.

## Market and open decisions

The proposed free Community edition includes the self-hosted controller, worker, CLI, MCP, and basic scheduling and checkpointing. Personal Pro would add a managed controller, remote access, notifications, backup, and advanced analytics at a trial price range of USD 9–15/month. Teams would add a shared pool, role-based access, audit, budgets, and team policies at USD 39–99/month. These are pricing hypotheses.

Comparison candidates include Jobd, HTCondor, and BOINC for job scheduling, SkyPilot, dstack, and Sparehand for compute orchestration, Tailscale, SSH, and remote IDEs for access, and AgentField, E2B, Daytona, and Coder for agent and development environments. Hands-on comparisons and user interviews should test whether owner priority, personal setup, and recovery on intermittently available machines matter in practice.

The proposed expansion moves from personal compute to agent hosting and team pools. An optional marketplace depends on third-party isolation, hardware verification, payments, fraud controls, and legal and operational decisions. Name, domain, package availability, trademark policy, commercial boundaries, and the choice between licenses such as Apache-2.0 and MIT remain open.

Source: [Turkish design v1.0](../Compute_Fabric_Urun_ve_Teknik_Tasarim_v1.0.pdf), pp. 1–3, 7–8, 11, 13, 15–16.
