package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/client"
	"github.com/CinarAksoy/Compute-Fabric/internal/eval"
	"github.com/CinarAksoy/Compute-Fabric/internal/scheduler"
)

var errEvalFailed = errors.New("evaluation suite detected one or more regressions")

func runEvalSuite(args []string) error {
	var fixturesDir, policyPath, outPath string
	for i := 0; i < len(args); i += 2 {
		if i+1 >= len(args) {
			return fmt.Errorf("%w: fabric eval suite --fixtures <dir> [--policy <file.json>] [--out <file.json>]", errUsage)
		}
		switch args[i] {
		case "--fixtures":
			fixturesDir = args[i+1]
		case "--policy":
			policyPath = args[i+1]
		case "--out":
			outPath = args[i+1]
		default:
			return fmt.Errorf("%w: unknown flag %s", errUsage, args[i])
		}
	}
	if fixturesDir == "" {
		return fmt.Errorf("%w: fabric eval suite --fixtures <dir> [--policy <file.json>] [--out <file.json>]", errUsage)
	}

	var policyOverride *eval.ReplayPolicy
	if policyPath != "" {
		p, err := eval.LoadPolicyFile(policyPath)
		if err != nil {
			return fmt.Errorf("%w: %v", errUsage, err)
		}
		policyOverride = &p
	}

	report, err := eval.RunSuite(fixturesDir, policyOverride)
	if err != nil {
		return err
	}

	if outPath != "" {
		if err := writeEvalJSON(outPath, report); err != nil {
			return err
		}
	}

	fmt.Printf("Eval Suite (%s) side_effects=%s redacted=%t: %d/%d cases passed (pass_rate=%.4f)\n",
		report.FixturesDir, report.SideEffects, report.Redacted, report.PassedCases, report.TotalCases, report.PassRate)
	for _, c := range report.Cases {
		statusLabel := "PASS"
		if !c.Passed {
			statusLabel = "FAIL"
		}
		fmt.Printf("  [%s] %s (%s): %d/%d checks passed",
			statusLabel, c.Name, c.File, c.Report.Passed, c.Report.TotalChecks)
		if c.Report.Summary.MigrationsObserved > 0 {
			fmt.Printf(" migrations=%d(%s)", c.Report.Summary.MigrationsObserved, strings.Join(c.Report.Summary.MigratedFromDeviceIDs, ","))
		}
		if c.Error != "" {
			fmt.Printf(" error=%s", c.Error)
		}
		fmt.Println()
		for _, d := range c.Report.Diffs {
			if !d.Passed {
				fmt.Printf("    diff %s: recorded=%q candidate=%q reason=%s", d.Check, d.Recorded, d.Candidate, d.ReasonCode)
				if d.Detail != "" {
					fmt.Printf(" (%s)", d.Detail)
				}
				fmt.Println()
			}
		}
	}
	if !report.AllPassed {
		return errEvalFailed
	}
	return nil
}

func runEvalOnline(ctx context.Context, ac *client.AgentClient, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: fabric eval <replay|suite|list|inspect> ...", errUsage)
	}
	switch args[0] {
	case "replay":
		var sourceType, sourceID, policyPath, outPath, key string
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric eval replay (--job <Jn> | --session <ASn> | --trace <tr_...>) [--policy <file.json>] [--out <file.json>] [--key <key>]", errUsage)
			}
			switch args[i] {
			case "--job":
				if sourceType != "" {
					return fmt.Errorf("%w: specify only one of --job, --session, or --trace", errUsage)
				}
				sourceType, sourceID = "job", args[i+1]
			case "--session":
				if sourceType != "" {
					return fmt.Errorf("%w: specify only one of --job, --session, or --trace", errUsage)
				}
				sourceType, sourceID = "session", args[i+1]
			case "--trace":
				if sourceType != "" {
					return fmt.Errorf("%w: specify only one of --job, --session, or --trace", errUsage)
				}
				sourceType, sourceID = "trace", args[i+1]
			case "--policy":
				policyPath = args[i+1]
			case "--out":
				outPath = args[i+1]
			case "--key":
				key = args[i+1]
			default:
				return fmt.Errorf("%w: unknown flag %s", errUsage, args[i])
			}
		}
		if sourceType == "" || sourceID == "" {
			return fmt.Errorf("%w: fabric eval replay (--job <Jn> | --session <ASn> | --trace <tr_...>) [--policy <file.json>] [--out <file.json>] [--key <key>]", errUsage)
		}
		switch sourceType {
		case "job":
			if _, err := scheduler.ParseID(sourceID, 'J'); err != nil {
				return err
			}
		case "session":
			if _, err := scheduler.ParseSessionID(sourceID); err != nil {
				return err
			}
		case "trace":
			if !scheduler.ValidTraceID(sourceID) {
				return fmt.Errorf("%w: invalid trace id", errUsage)
			}
		}

		var policyPtr *eval.ReplayPolicy
		if policyPath != "" {
			p, err := eval.LoadPolicyFile(policyPath)
			if err != nil {
				return fmt.Errorf("%w: %v", errUsage, err)
			}
			policyPtr = &p
		}
		if key == "" {
			var err error
			key, err = randomKey()
			if err != nil {
				return err
			}
		}
		fmt.Fprintln(os.Stderr, "Replay key:", key)

		report, err := ac.CreateReplay(ctx, key, client.CreateReplayRequest{
			SourceType:  sourceType,
			SourceID:    sourceID,
			SideEffects: eval.SideEffectsDisabled,
			Policy:      policyPtr,
		})
		if err != nil {
			return err
		}
		if outPath != "" {
			if err := writeEvalJSON(outPath, report); err != nil {
				return err
			}
		}
		printEvalReport(report)
		return nil

	case "list":
		opts := client.ListReplaysOptions{Limit: 25}
		for i := 1; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return fmt.Errorf("%w: fabric eval list [--source-type job|session|trace] [--source-id ID] [--limit N]", errUsage)
			}
			switch args[i] {
			case "--source-type":
				opts.SourceType = args[i+1]
			case "--source-id":
				opts.SourceID = args[i+1]
			case "--subject":
				opts.Subject = args[i+1]
			case "--limit":
				n, err := strconv.Atoi(args[i+1])
				if err != nil || n < 1 || n > 100 {
					return fmt.Errorf("%w: invalid --limit", errUsage)
				}
				opts.Limit = n
			default:
				return fmt.Errorf("%w: unknown flag %s", errUsage, args[i])
			}
		}
		list, err := ac.ListReplays(ctx, opts)
		if err != nil {
			return err
		}
		if len(list.Replays) == 0 {
			fmt.Println("No replay evaluations found.")
			return nil
		}
		for _, r := range list.Replays {
			fmt.Printf("%s %s=%s subject=%s passed=%d/%d (rate=%.4f) redacted=%t at=%s\n",
				r.EvalID, r.SourceType, r.SourceID, r.Subject, r.Passed, r.TotalChecks, r.PassRate, r.Redacted, r.CreatedAt.Format(time.RFC3339))
		}
		return nil

	case "inspect":
		if len(args) != 2 {
			return fmt.Errorf("%w: fabric eval inspect <EVn>", errUsage)
		}
		if _, err := scheduler.ParseReplayID(args[1]); err != nil {
			return err
		}
		report, err := ac.GetReplay(ctx, args[1])
		if err != nil {
			return err
		}
		printEvalReport(report)
		return nil

	default:
		return fmt.Errorf("%w: fabric eval <replay|suite|list|inspect> ...", errUsage)
	}
}

func printEvalReport(report *eval.EvalReport) {
	replayedSuffix := ""
	if report.Replayed != nil {
		replayedSuffix = fmt.Sprintf(" replayed=%t", *report.Replayed)
	}
	fmt.Printf("Eval %s (%s=%s) side_effects=%s redacted=%t passed=%d/%d (pass_rate=%.4f)%s\n",
		report.EvalID, report.SourceType, report.SourceID, report.SideEffects, report.Redacted,
		report.Passed, report.TotalChecks, report.PassRate, replayedSuffix)
	if report.TraceID != "" {
		fmt.Printf("  Trace ID: %s\n", report.TraceID)
	}
	fmt.Printf("  Summary:  jobs=%d attempts=%d checkpoints=%d migrations=%d audit_events=%d runtime=%dms checkpoint=%dms\n",
		report.Summary.JobsEvaluated, report.Summary.AttemptsEvaluated, report.Summary.CheckpointsEvaluated,
		report.Summary.MigrationsObserved, report.Summary.AuditEventsEvaluated,
		report.Summary.TotalRuntimeMS, report.Summary.TotalCheckpointMS)
	if len(report.Summary.MigratedFromDeviceIDs) > 0 {
		fmt.Printf("  Migrated from devices: %s\n", strings.Join(report.Summary.MigratedFromDeviceIDs, ", "))
	}
	for _, d := range report.Diffs {
		mark := "PASS"
		if !d.Passed {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %s: recorded=%q candidate=%q reason=%s", mark, d.Check, d.Recorded, d.Candidate, d.ReasonCode)
		if d.Detail != "" {
			fmt.Printf(" (%s)", d.Detail)
		}
		fmt.Println()
	}
}

func writeEvalJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
	}
	return os.WriteFile(path, raw, 0600)
}
