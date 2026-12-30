//go:build linux

package execution

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type attemptCgroup struct {
	path  string
	dirFD int
}

// close releases the open cgroup directory descriptor (if any).
func (cg *attemptCgroup) close() {
	if cg != nil && cg.dirFD >= 0 {
		_ = syscall.Close(cg.dirFD)
		cg.dirFD = -1
	}
}

func resolveCandidateCgroupRoot(override string) (string, bool) {
	raw := strings.TrimSpace(override)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("FABRIC_CGROUP_ROOT"))
	}
	if raw != "" {
		if !filepath.IsAbs(raw) {
			return "", false
		}
		clean := filepath.Clean(raw)
		if clean != raw {
			return "", false
		}
		// Reject symlink traversal out of the expected cgroup hierarchy.
		resolved, err := filepath.EvalSymlinks(clean)
		if err != nil || resolved != clean {
			return "", false
		}
		if override == "" && clean != linuxCgroupMount && !strings.HasPrefix(clean, linuxCgroupMount+"/") {
			return "", false
		}
		return clean, true
	}
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", false
	}
	rel, ok := parseSelfCgroupV2(string(data))
	if !ok {
		return "", false
	}
	candidate := filepath.Join(linuxCgroupMount, strings.TrimPrefix(rel, "/"))
	return filepath.Clean(candidate), true
}

// detectCgroupV2Root checks whether a delegated, writable unified cgroup v2
// directory is available for creating per-attempt child cgroups.
func detectCgroupV2Root(override string) (string, bool) {
	root, ok := resolveCandidateCgroupRoot(override)
	if !ok {
		return "", false
	}
	if override == "" {
		if _, err := os.Stat(filepath.Join(root, "cgroup.controllers")); err != nil {
			// Also allow unified mount root where cgroup.controllers exists at mount root.
			if _, err2 := os.Stat(filepath.Join(linuxCgroupMount, "cgroup.controllers")); err2 != nil {
				return "", false
			}
		}
	}
	probeName := fmt.Sprintf(".fabric-probe-%d-%d", os.Getpid(), time.Now().UnixNano())
	probeDir := filepath.Join(root, probeName)
	if err := os.Mkdir(probeDir, 0700); err != nil {
		return "", false
	}
	defer os.Remove(probeDir)
	// Confirm cgroup.procs exists (real cgroupfs, or explicit test override).
	procsPath := filepath.Join(probeDir, "cgroup.procs")
	if _, err := os.Stat(procsPath); err != nil {
		return "", false
	}
	return root, true
}

func (r Runner) SupervisionMode() string {
	if _, ok := detectCgroupV2Root(r.CgroupRoot); ok {
		return SupervisionCgroupV2
	}
	return SupervisionPGIDOnly
}

func (r Runner) createAttemptCgroup(attempt, stateHash string) (*attemptCgroup, error) {
	root, ok := detectCgroupV2Root(r.CgroupRoot)
	if !ok {
		return nil, nil
	}
	if !validAttemptToken(attempt) {
		return nil, fmt.Errorf("invalid attempt id %q for cgroup", attempt)
	}
	cgPath := filepath.Join(root, linuxCgroupPrefix(stateHash)+attempt)
	if err := os.Mkdir(cgPath, 0700); err != nil {
		slog.Warn("cgroup v2 mkdir failed; falling back to pgid_only", "attempt", attempt, "error", err.Error())
		return nil, nil
	}
	cg := &attemptCgroup{path: cgPath, dirFD: -1}
	applyCgroupLimit := func(filename string, value uint64) {
		if value == 0 {
			return
		}
		target := filepath.Join(cgPath, filename)
		if _, err := os.Stat(target); err != nil {
			slog.Warn("cgroup v2 limit file unavailable; controller not delegated", "file", filename, "attempt", attempt)
			return
		}
		if err := os.WriteFile(target, []byte(strconv.FormatUint(value, 10)), 0600); err != nil {
			slog.Warn("cgroup v2 limit write failed", "file", filename, "attempt", attempt, "error", err.Error())
		}
	}
	if r.CgroupMemoryMaxMiB > 0 {
		applyCgroupLimit("memory.max", uint64(r.CgroupMemoryMaxMiB)*(1<<20))
	}
	if r.CgroupPIDsMax > 0 {
		applyCgroupLimit("pids.max", uint64(r.CgroupPIDsMax))
	}
	if fd, err := syscall.Open(cgPath, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0); err == nil {
		cg.dirFD = fd
	}
	return cg, nil
}

func attachPIDToCgroup(cgPath string, pid int) error {
	return os.WriteFile(filepath.Join(cgPath, "cgroup.procs"), []byte(strconv.Itoa(pid)), 0600)
}

func cleanupCgroupDir(cgPath string) error {
	info, err := os.Stat(cgPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return ErrUncertain
	}
	if !info.IsDir() {
		return ErrUncertain
	}
	killPath := filepath.Join(cgPath, "cgroup.kill")
	if _, err := os.Stat(killPath); err == nil {
		_ = os.WriteFile(killPath, []byte("1"), 0600)
	}
	killListed := func() error {
		data, err := os.ReadFile(filepath.Join(cgPath, "cgroup.procs"))
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return ErrUncertain
		}
		for _, pid := range parseCgroupProcs(string(data)) {
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
				return ErrUncertain
			}
		}
		return nil
	}
	if err := killListed(); err != nil {
		return err
	}
	deadline := Clock() + 4*time.Second
	for Clock() < deadline {
		data, err := os.ReadFile(filepath.Join(cgPath, "cgroup.procs"))
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return ErrUncertain
		}
		if len(parseCgroupProcs(string(data))) == 0 {
			if rmErr := os.Remove(cgPath); rmErr == nil || os.IsNotExist(rmErr) {
				return nil
			}
		} else {
			if _, kerr := os.Stat(killPath); kerr == nil {
				_ = os.WriteFile(killPath, []byte("1"), 0600)
			}
			_ = killListed()
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(cgPath); os.IsNotExist(err) {
		return nil
	}
	return ErrUncertain
}
