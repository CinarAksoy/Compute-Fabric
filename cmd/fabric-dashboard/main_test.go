package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestBrowserEnvDropsCallerToken(t *testing.T) {
	in := []string{
		"PATH=/usr/bin",
		"FABRIC_CALLER_TOKEN=secret-owner-token",
		"fabric_caller_token=secret-lowercase",
		"FABRIC_CALLER_TOKEN_FILE=/home/owner/token",
		"=C:=C:\\",
		"HOME=/home/owner",
	}
	got := browserEnv(in)
	want := []string{"PATH=/usr/bin", "FABRIC_CALLER_TOKEN_FILE=/home/owner/token", "=C:=C:\\", "HOME=/home/owner"}
	if !slices.Equal(got, want) {
		t.Fatalf("browserEnv = %q, want %q", got, want)
	}
}

func TestReadTokenFileRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("  first-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if tok, err := readTokenFile(path); err != nil || tok != "first-token" {
		t.Fatalf("readTokenFile = %q, %v", tok, err)
	}
	if err := os.WriteFile(path, []byte("second-token"), 0600); err != nil {
		t.Fatal(err)
	}
	if tok, err := readTokenFile(path); err != nil || tok != "second-token" {
		t.Fatalf("rotated readTokenFile = %q, %v", tok, err)
	}
	if err := os.WriteFile(path, []byte(" \n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readTokenFile(path); err == nil {
		t.Fatal("expected empty token file to fail")
	}
	if _, err := readTokenFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("expected missing token file to fail")
	}
}
