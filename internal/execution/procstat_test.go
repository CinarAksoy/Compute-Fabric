package execution

import "testing"

func TestParseProcStat(t *testing.T) {
	// Include spaces and nested parentheses inside comm to verify LastIndexByte(')').
	line := "1234 (my worker (v2)) S 100 1234 100 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 4 0 987654 123456 789\n"
	st, err := parseProcStat(line)
	if err != nil {
		t.Fatalf("parseProcStat failed: %v", err)
	}
	if st.State != 'S' || st.PPID != 100 || st.PGRP != 1234 || st.StartTicks != 987654 {
		t.Fatalf("unexpected stat: %+v", st)
	}

	zLine := "42 (sum) Z 1 42 42 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 555 0 0"
	zst, err := parseProcStat(zLine)
	if err != nil || zst.State != 'Z' || zst.StartTicks != 555 {
		t.Fatalf("unexpected zombie stat: %+v err=%v", zst, err)
	}

	for _, bad := range []string{"", "123 (no-close", "123 (a) S 1 2", "123 () S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19"} {
		if _, err := parseProcStat(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestParseSelfCgroupV2AndPathValidation(t *testing.T) {
	doc := "12:memory:/user.slice\n0::/user.slice/user-1000.slice/session-1.scope\n"
	rel, ok := parseSelfCgroupV2(doc)
	if !ok || rel != "/user.slice/user-1000.slice/session-1.scope" {
		t.Fatalf("unexpected cgroup v2 path: %q ok=%v", rel, ok)
	}
	if _, ok := parseSelfCgroupV2("12:memory:/legacy\n"); ok {
		t.Fatal("expected cgroup v1-only doc to fail")
	}

	hash := linuxStateHash("/home/ubuntu/worker-state")
	prefix := linuxCgroupPrefix(hash)
	good := "/sys/fs/cgroup/user.slice/user-1000.slice/" + prefix + "A42"
	if !validateCgroupChildPath(good, "/sys/fs/cgroup/user.slice/user-1000.slice", hash) {
		t.Fatalf("expected valid cgroup child path: %s", good)
	}
	if !validateCgroupChildPath(good, "", hash) {
		t.Fatalf("expected valid cgroup child path under mount root: %s", good)
	}
	for _, bad := range []string{
		"/tmp/" + prefix + "A42",
		"/sys/fs/cgroup/user.slice/other-A42",
		"/sys/fs/cgroup/user.slice/" + prefix + "../escape",
		"/sys/fs/cgroup/nested/dir/" + prefix + "A42",
	} {
		if validateCgroupChildPath(bad, "/sys/fs/cgroup/user.slice", hash) {
			t.Fatalf("expected rejection for %s", bad)
		}
	}

	pids := parseCgroupProcs("101\n202\n  303 \n")
	if len(pids) != 3 || pids[0] != 101 || pids[2] != 303 {
		t.Fatalf("unexpected pids: %v", pids)
	}
}
