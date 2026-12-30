//go:build windows

package main

import (
	"testing"
	"unsafe"
)

func TestSingleInstanceMutexAndNotifyIconLayout(t *testing.T) {
	if got := unsafe.Sizeof(notifyIconDataW{}); got != 976 {
		t.Fatalf("unexpected NOTIFYICONDATAW size on AMD64: got %d want 976", got)
	}
	if got := unsafe.Sizeof(wndClassExW{}); got != 80 {
		t.Fatalf("unexpected WNDCLASSEXW size on AMD64: got %d want 80", got)
	}
	if got := unsafe.Sizeof(msg{}); got != 48 {
		t.Fatalf("unexpected MSG size on AMD64: got %d want 48", got)
	}
	if got := unsafe.Sizeof(iconInfo{}); got != 32 {
		t.Fatalf("unexpected ICONINFO size on AMD64: got %d want 32", got)
	}

	dir := t.TempDir()
	release1, dup1, err := acquireSingleInstance(dir)
	if err != nil || dup1 {
		t.Fatalf("first mutex acquire failed: dup=%v err=%v", dup1, err)
	}
	_, dup2, err := acquireSingleInstance(dir)
	if err != nil || !dup2 {
		t.Fatalf("second mutex acquire should detect existing instance: dup=%v err=%v", dup2, err)
	}
	release1()

	release3, dup3, err := acquireSingleInstance(dir)
	if err != nil || dup3 {
		t.Fatalf("mutex acquire after release failed: dup=%v err=%v", dup3, err)
	}
	release3()
}
