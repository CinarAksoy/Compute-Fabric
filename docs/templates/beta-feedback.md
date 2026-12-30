# Compute Fabric External Beta Feedback & Interview Template

Use this template for the **20-tester Phase 5 external beta study** defined in [roadmap.md](../roadmap.md) and [controller-step-16.md](../plans/controller-step-16.md). Do **not** record bearer tokens, enrollment tokens, personal file contents, or screenshots containing private data.

## 1. Tester & Environment

- **Tester ID (anonymized):** `BETA-__`
- **Date:** `YYYY-MM-DD`
- **Primary OS / Arch:** `Windows 11 AMD64 / macOS ARM64 / Linux ...`
- **Worker host hardware:** `CPU cores / RAM / GPU model (or none)`
- **Controller topology:** `Local PG17 / Self-hosted VPS / Oracle ARM64`
- **Optional features used:** `[ ] Docker go-test  [ ] Private service-demo  [ ] MCP agent  [ ] NVIDIA GPU`

## 2. Quantitative Onboarding & Reliability Metrics

| Metric | Recorded Value | Target |
| --- | --- | --- |
| Release bundle checksum verification succeeded? | `Yes / No` | `Yes` |
| Time from bundle extract to Worker `READY` (`enroll_time`) | `__ min __ s` | `< 5 min` |
| Time from bundle extract to first `SUCCEEDED` remote job (`first_job_time`) | `__ min __ s` | `< 10 min` |
| Required admin/elevation or manual env-var workarounds? | `Yes / No (describe)` | `No` |
| Completed 10,000-record `batch` pause/resume cleanly? | `Yes / No / Skipped` | `Yes` |
| Number of active days used in first 7 days (`repeat_days_7d`) | `__ / 7` | Record baseline |
| Number of owner-interruption surprises (job ran when you were active) | `__` | `0` |
| Clean uninstall preserved unrelated user files? | `Yes / No / Not tested` | `Yes` |

## 3. Owner-Priority & Trust Rating (1 = low, 5 = high)

- **Setup clarity (`fabric init` + quickstart):** `__ / 5`
- **Confidence that the PC stays mine (tray + offline stop + quiet hours):** `__ / 5`
- **Comfort with privacy boundary (no keystrokes/titles/screenshots):** `__ / 5`
- **Dashboard usefulness (`fabric-dashboard`):** `__ / 5`
- **Likelihood to keep running after beta:** `__ / 5`

## 4. Structured Interview Questions

1. **Where did you hesitate or get stuck during installation, enrollment, or your first job?**
2. **Did Worker activity ever slow down, distract, or surprise you while using your PC? What happened when you used Pause or Emergency Stop?**
3. **What concrete job, build, test, or workflow did you actually run on Compute Fabric over the last week (instead of running it locally or paying for cloud compute)?**
4. **If Compute Fabric disappeared tomorrow, what alternative would you use instead, and what specifically would you miss (or not miss)?**
5. **For coding-agent users (`fabric-mcp`): did approvals, artifact inspection, and automatic target selection feel trustworthy and clear?**
6. **Top 3 bugs or rough edges blocking daily use:**
   1. ...
   2. ...
   3. ...

## 5. Aggregate Beta Gate Summary (maintained by maintainer)

- **Testers recruited / completed:** `__ / 20`
- **Setup completion rate:** `__%`
- **Median Worker enrollment time:** `__ min`
- **Median time-to-first-job:** `__ min`
- **7-day repeat usage rate:** `__%`
- **Open owner-priority / security defects:** `__` (must be `0`)
