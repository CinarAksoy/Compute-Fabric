package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
)

type config struct {
	BatchExe        string   `json:"batch_exe"`
	PaceMS          int      `json:"pace_ms,omitempty"`
	BarrierRecord   uint64   `json:"barrier_record,omitempty"`
	BarrierAttempts []string `json:"barrier_attempts,omitempty"`
	BarrierDir      string   `json:"barrier_dir,omitempty"`
	HangOnSave      bool     `json:"hang_on_save,omitempty"`
}

func main() {
	cfgPath := filepath.Join(filepath.Dir(os.Args[0]), "batchwrap.json")
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		os.Exit(2)
	}
	var cfg config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		os.Exit(2)
	}
	args := append([]string(nil), os.Args[1:]...)
	attemptID := ""
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--attempt-id" {
			attemptID = args[i+1]
		}
	}
	if cfg.PaceMS > 0 {
		args = append(args, "--pace-ms", strconv.Itoa(cfg.PaceMS))
	}
	if cfg.HangOnSave {
		args = append(args, "--hang-on-save")
	}
	if cfg.BarrierRecord > 0 && attemptMatches(attemptID, cfg.BarrierAttempts) {
		args = append(args,
			"--barrier-record", strconv.FormatUint(cfg.BarrierRecord, 10),
			"--barrier-ready", filepath.Join(cfg.BarrierDir, attemptID+".ready"),
			"--barrier-release", filepath.Join(cfg.BarrierDir, attemptID+".release"),
		)
	}
	cmd := exec.Command(cfg.BatchExe, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			os.Exit(exitErr.ExitCode())
		}
		os.Exit(1)
	}
}

func attemptMatches(id string, list []string) bool {
	if len(list) == 0 {
		return true
	}
	for _, item := range list {
		if item == id {
			return true
		}
	}
	return false
}
