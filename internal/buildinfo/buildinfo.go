// Package buildinfo holds reproducible release metadata embedded via -ldflags -X.
package buildinfo

import "fmt"

var (
	Version = "0.5.0-beta.1"
	Commit  = "dev"
	Date    = "unknown"
)

func String(tool string) string {
	return fmt.Sprintf("%s %s (commit=%s, built=%s)", tool, Version, Commit, Date)
}
