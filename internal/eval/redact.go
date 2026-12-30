package eval

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

var (
	pemBlockPattern = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]+-----.*?(?:-----END [A-Z0-9 ]+-----|$)`)
	bearerPattern   = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{6,}`)
	secretTokenPat  = regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{12,}|\bgithub_pat_[A-Za-z0-9_]{12,}|\bsk-[A-Za-z0-9_-]{10,}|\b(?:AKIA|ASIA)[0-9A-Z]{16}\b|\bxox[abprs]-[A-Za-z0-9-]{10,}`)
	kvSecretPattern = regexp.MustCompile(`(?i)\b(token|password|passwd|passphrase|secret|api[_-]?key|access[_-]?key|private[_-]?key|client[_-]?secret|authorization)\s*([:=])\s*(?:"[^"]*"|'[^']*'|[^\s,;&]+)`)
	winCredPathPat  = regexp.MustCompile(`(?i)[A-Za-z]:\\(?:[^\s"',;]+\\)*(?:\.ssh|\.aws|\.gnupg|secrets|credentials|callers\.json|\.env|[^\s"',;]*\.(?:pem|key)|id_(?:rsa|ed25519))(?:\\[^\s"',;]+)*`)
	unixCredPathPat = regexp.MustCompile(`(?i)(?:/[^\s"',;]+)*/(?:\.ssh|\.aws|\.gnupg|secrets|credentials|callers\.json|\.env|[^\s"',;]*\.(?:pem|key)|id_(?:rsa|ed25519))(?:/[^\s"',;]+)*`)
)

// RedactString deterministically removes recognizable credential values,
// PEM blocks, secret key=value assignments, and Windows/POSIX credential paths.
func RedactString(s string) string {
	if s == "" {
		return ""
	}
	out := pemBlockPattern.ReplaceAllString(s, "[REDACTED]")
	out = bearerPattern.ReplaceAllString(out, "Bearer [REDACTED]")
	out = secretTokenPat.ReplaceAllString(out, "[REDACTED]")
	out = kvSecretPattern.ReplaceAllString(out, "$1$2[REDACTED]")
	out = winCredPathPat.ReplaceAllString(out, "[REDACTED_PATH]")
	out = unixCredPathPat.ReplaceAllString(out, "[REDACTED_PATH]")
	return collapseControlChars(out)
}

func collapseControlChars(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\r' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

func truncateString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

func sanitizeField(s string, maxLen int) string {
	return truncateString(RedactString(s), maxLen)
}

// SanitizeReport redacts every text field in report, stamps Redacted = true
// and SideEffects = "disabled", ensures marshaled JSON is <= MaxReportBytes
// (128 KiB), and returns both the sanitized report and its canonical JSON bytes.
func SanitizeReport(r EvalReport) (EvalReport, []byte, error) {
	out := r
	out.SideEffects = SideEffectsDisabled
	out.Redacted = true
	out.Owner = sanitizeField(out.Owner, 64)
	out.Subject = sanitizeField(out.Subject, 64)
	out.SourceID = sanitizeField(out.SourceID, 64)

	if out.Policy != nil {
		p := out.Policy.Canonical()
		out.Policy = &p
	}

	sanitizedDiffs := make([]EvalCheckDiff, 0, len(out.Diffs))
	for _, d := range out.Diffs {
		sanitizedDiffs = append(sanitizedDiffs, EvalCheckDiff{
			Check:      sanitizeField(d.Check, 64),
			Passed:     d.Passed,
			Recorded:   sanitizeField(d.Recorded, 256),
			Candidate:  sanitizeField(d.Candidate, 256),
			ReasonCode: sanitizeField(d.ReasonCode, 64),
			Detail:     sanitizeField(d.Detail, 256),
		})
	}
	out.Diffs = sanitizedDiffs

	raw, err := json.Marshal(out)
	if err != nil {
		return out, nil, err
	}
	if len(raw) <= MaxReportBytes {
		return out, raw, nil
	}

	// Deterministically truncate trailing diffs while retaining a final summary
	// marker so the marshaled report strictly stays <= MaxReportBytes.
	origCount := len(out.Diffs)
	lo, hi := 0, origCount
	var bestReport EvalReport
	var bestRaw []byte
	for lo <= hi {
		mid := (lo + hi) / 2
		cand := out
		retained := make([]EvalCheckDiff, 0, mid+1)
		retained = append(retained, out.Diffs[:mid]...)
		retained = append(retained, EvalCheckDiff{
			Check:      "report_truncated",
			Passed:     true,
			Recorded:   fmt.Sprintf("%d checks", origCount),
			Candidate:  fmt.Sprintf("%d retained", mid),
			ReasonCode: "SIZE_CAPPED",
			Detail:     fmt.Sprintf("report capped to %d bytes; %d trailing checks omitted", MaxReportBytes, origCount-mid),
		})
		cand.Diffs = retained
		b, merr := json.Marshal(cand)
		if merr != nil {
			return out, nil, merr
		}
		if len(b) <= MaxReportBytes {
			bestReport = cand
			bestRaw = b
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	if len(bestRaw) == 0 {
		// Extreme fallback: emit empty diffs with size-cap marker.
		out.Diffs = []EvalCheckDiff{{
			Check:      "report_truncated",
			Passed:     true,
			Recorded:   fmt.Sprintf("%d checks", origCount),
			Candidate:  "0 retained",
			ReasonCode: "SIZE_CAPPED",
		}}
		out.Summary.MigratedFromDeviceIDs = nil
		b, merr := json.Marshal(out)
		if merr != nil {
			return out, nil, merr
		}
		return out, b, nil
	}
	return bestReport, bestRaw, nil
}
