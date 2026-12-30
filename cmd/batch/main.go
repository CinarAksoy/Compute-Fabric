package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/CinarAksoy/Compute-Fabric/internal/checkpoint"
	"github.com/CinarAksoy/Compute-Fabric/internal/demo"
)

func main() {
	code := run(os.Args[1:])
	os.Exit(code)
}

func run(args []string) int {
	fs := flag.NewFlagSet("batch", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var (
		totalStr       string
		jobID          string
		attemptID      string
		deviceID       string
		jobDir         string
		requestFile    string
		stageDir       string
		resumeManifest string
		resumeDigest   string
		resumeGen      uint
		resumeDeviceID string
		paceMS         int
		barrierRecord  uint64
		barrierReady   string
		barrierRelease string
		hangOnSave     bool
	)
	fs.StringVar(&totalStr, "total", "", "total records to process (1..1000000)")
	fs.StringVar(&jobID, "job-id", "", "job identifier")
	fs.StringVar(&attemptID, "attempt-id", "", "attempt identifier")
	fs.StringVar(&deviceID, "device-id", "", "device identifier")
	fs.StringVar(&jobDir, "job-dir", "", "isolated per-job directory")
	fs.StringVar(&requestFile, "request-file", "", "attempt-specific checkpoint request signal path")
	fs.StringVar(&stageDir, "stage-dir", "", "attempt-specific staging directory")
	fs.StringVar(&resumeManifest, "resume-manifest", "", "optional committed manifest filename under manifests/")
	fs.StringVar(&resumeDigest, "resume-digest", "", "expected SHA-256 digest of resume manifest")
	fs.UintVar(&resumeGen, "resume-generation", 0, "expected generation of resume manifest")
	fs.StringVar(&resumeDeviceID, "resume-device-id", "", "optional source device identifier of resume manifest (defaults to --device-id)")
	// Test-only pacing / deterministic barrier flags (never supplied by user job arguments).
	fs.IntVar(&paceMS, "pace-ms", 0, "optional per-100-record delay in milliseconds for testing")
	fs.Uint64Var(&barrierRecord, "barrier-record", 0, "optional record ID at which to wait for barrier release")
	fs.StringVar(&barrierReady, "barrier-ready", "", "optional path to touch when barrier-record is reached")
	fs.StringVar(&barrierRelease, "barrier-release", "", "optional path to wait for before continuing past barrier-record")
	fs.BoolVar(&hangOnSave, "hang-on-save", false, "test-only flag: hang when checkpoint is requested")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		return 2
	}
	total, err := demo.BatchArguments([]string{totalStr})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if err := verifyUnderJobDir(jobDir, requestFile, stageDir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	if resumeDeviceID == "" {
		resumeDeviceID = deviceID
	}
	helper, err := checkpoint.OpenWithSourceDevice(jobDir, jobID, attemptID, deviceID, resumeDeviceID, total, requestFile, stageDir, resumeManifest, resumeDigest, uint32(resumeGen))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if paceMS > 0 || barrierRecord > 0 || hangOnSave {
		helper.OnRecord = func(id uint64) {
			if paceMS > 0 && id%100 == 0 {
				time.Sleep(time.Duration(paceMS) * time.Millisecond)
			}
			if barrierRecord > 0 && id == barrierRecord {
				if barrierReady != "" {
					_ = os.WriteFile(barrierReady, []byte("ready"), 0600)
				}
				for barrierRelease != "" {
					if _, err := os.Stat(barrierRelease); err == nil {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			if hangOnSave && checkpoint.Requested(requestFile) {
				for {
					time.Sleep(time.Second)
				}
			}
		}
	}
	summary, err := helper.Run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	encoded, err := json.Marshal(summary)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println(string(encoded))
	if summary.Status == "CHECKPOINTED" {
		return checkpoint.ExitCodeCheckpointed
	}
	return 0
}

func verifyUnderJobDir(jobDir, requestFile, stageDir string) error {
	validJob, err := checkpoint.ValidateRoot(jobDir)
	if err != nil {
		return err
	}
	validStage, err := checkpoint.ValidateRoot(stageDir)
	if err != nil {
		return err
	}
	relStage, err := filepath.Rel(validJob, validStage)
	if err != nil || relStage == ".." || len(relStage) >= 3 && relStage[:3] == ".."+string(filepath.Separator) {
		return errors.New("stage-dir must reside under job-dir")
	}
	reqDir, err := checkpoint.ValidateRoot(filepath.Dir(requestFile))
	if err != nil {
		return err
	}
	relReq, err := filepath.Rel(validJob, reqDir)
	if err != nil || relReq == ".." || len(relReq) >= 3 && relReq[:3] == ".."+string(filepath.Separator) {
		return errors.New("request-file must reside under job-dir")
	}
	return nil
}
