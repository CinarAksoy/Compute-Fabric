package execution

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path"
	"regexp"
	"strconv"
	"strings"
)

const (
	linuxJournalVersion = 1
	linuxPhaseLaunching = "launching"
	linuxPhaseRunning   = "running"
	SupervisionCgroupV2 = "cgroup_v2"
	SupervisionPGIDOnly = "pgid_only"
	linuxCgroupMount    = "/sys/fs/cgroup"
)

var validAttemptIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

type linuxJobJournal struct {
	Version         int    `json:"version"`
	WorkerStateHash string `json:"worker_state_hash"`
	AttemptID       string `json:"attempt_id"`
	Phase           string `json:"phase"`
	PID             int    `json:"pid"`
	PGID            int    `json:"pgid"`
	StartTicks      uint64 `json:"start_ticks"`
	BootID          string `json:"boot_id,omitempty"`
	CgroupPath      string `json:"cgroup_path,omitempty"`
}

// procStatFields holds the subset of /proc/<pid>/stat used for liveness and
// PID-reuse-safe process-group verification.
type procStatFields struct {
	State      byte
	PPID       int
	PGRP       int
	StartTicks uint64
}

// parseProcStat parses a Linux /proc/<pid>/stat line, handling process names
// containing spaces or nested parentheses via the final ')'.
func parseProcStat(line string) (procStatFields, error) {
	s := strings.TrimSpace(line)
	closeIdx := strings.LastIndexByte(s, ')')
	openIdx := strings.IndexByte(s, '(')
	if openIdx < 0 || closeIdx <= openIdx+1 || closeIdx+1 >= len(s) {
		return procStatFields{}, errors.New("malformed /proc stat line")
	}
	fields := strings.Fields(s[closeIdx+1:])
	// After ')', field 0 is state (3), field 1 is ppid (4), field 2 is pgrp (5),
	// and field 19 is starttime in clock ticks since boot (22).
	if len(fields) < 20 || len(fields[0]) == 0 {
		return procStatFields{}, errors.New("truncated /proc stat fields")
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil {
		return procStatFields{}, errors.New("invalid ppid in /proc stat")
	}
	pgrp, err := strconv.Atoi(fields[2])
	if err != nil || pgrp <= 0 {
		return procStatFields{}, errors.New("invalid pgrp in /proc stat")
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return procStatFields{}, errors.New("invalid starttime in /proc stat")
	}
	return procStatFields{
		State:      fields[0][0],
		PPID:       ppid,
		PGRP:       pgrp,
		StartTicks: ticks,
	}, nil
}

// parseSelfCgroupV2 extracts the relative unified cgroup v2 path from a
// /proc/self/cgroup document (the "0::..." entry).
func parseSelfCgroupV2(doc string) (string, bool) {
	for _, rawLine := range strings.Split(doc, "\n") {
		line := strings.TrimSpace(rawLine)
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		rel := strings.TrimPrefix(line, "0::")
		if rel == "" || !strings.HasPrefix(rel, "/") {
			return "", false
		}
		clean := path.Clean(rel)
		if clean == ".." || strings.HasPrefix(clean, "/..") {
			return "", false
		}
		return clean, true
	}
	return "", false
}

func linuxStateHash(stateDir string) string {
	sum := sha256.Sum256([]byte(path.Clean(strings.ReplaceAll(stateDir, `\`, `/`))))
	return hex.EncodeToString(sum[:])
}

func linuxCgroupPrefix(stateHash string) string {
	if len(stateHash) < 12 {
		return "fabric-" + stateHash + "-"
	}
	return "fabric-" + stateHash[:12] + "-"
}

func validAttemptToken(attempt string) bool {
	return validAttemptIDRe.MatchString(attempt) && !strings.Contains(attempt, "..")
}

// validateCgroupChildPath checks that target is a safe per-attempt child
// directory directly inside allowedRoot (or under /sys/fs/cgroup when
// allowedRoot is empty) carrying this Worker's fabric-<hash12>- prefix.
func validateCgroupChildPath(target, allowedRoot, stateHash string) bool {
	if target == "" || !strings.HasPrefix(target, "/") {
		return false
	}
	cleanTarget := path.Clean(target)
	if cleanTarget != target || cleanTarget == "/" || strings.Contains(target, "\x00") {
		return false
	}
	parent := path.Dir(cleanTarget)
	base := path.Base(cleanTarget)
	if !strings.HasPrefix(base, linuxCgroupPrefix(stateHash)) {
		return false
	}
	attemptPart := strings.TrimPrefix(base, linuxCgroupPrefix(stateHash))
	if !validAttemptToken(attemptPart) {
		return false
	}
	if allowedRoot != "" {
		cleanRoot := path.Clean(allowedRoot)
		return cleanRoot == allowedRoot && strings.HasPrefix(cleanRoot, "/") && parent == cleanRoot
	}
	return strings.HasPrefix(parent, linuxCgroupMount+"/") || parent == linuxCgroupMount
}

// parseCgroupProcs parses integer PIDs from a cgroup.procs file.
func parseCgroupProcs(doc string) []int {
	var pids []int
	for _, field := range strings.Fields(doc) {
		pid, err := strconv.Atoi(field)
		if err == nil && pid > 0 {
			pids = append(pids, pid)
		}
	}
	return pids
}
