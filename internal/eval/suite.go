package eval

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// LoadPolicyFile parses a strict JSON ReplayPolicy file from disk.
func LoadPolicyFile(path string) (ReplayPolicy, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ReplayPolicy{}, fmt.Errorf("read policy file: %w", err)
	}
	var p ReplayPolicy
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return ReplayPolicy{}, fmt.Errorf("parse policy file: %w", err)
	}
	if err := ValidatePolicy(p); err != nil {
		return ReplayPolicy{}, err
	}
	return p.Canonical(), nil
}

// RunSuite loads every sorted *.json fixture in fixturesDir, executes
// deterministic offline evaluation with side_effects="disabled", verifies
// fixture expectations and redaction invariants, and returns a SuiteReport.
func RunSuite(fixturesDir string, policyOverride *ReplayPolicy) (SuiteReport, error) {
	if policyOverride != nil {
		if err := ValidatePolicy(*policyOverride); err != nil {
			return SuiteReport{}, err
		}
	}
	entries, err := os.ReadDir(fixturesDir)
	if err != nil {
		return SuiteReport{}, fmt.Errorf("read fixtures directory: %w", err)
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name()), ".json") {
			continue
		}
		files = append(files, entry.Name())
	}
	slices.Sort(files)
	if len(files) == 0 {
		return SuiteReport{}, errors.New("no *.json fixtures found in " + fixturesDir)
	}

	suite := SuiteReport{
		FixturesDir: fixturesDir,
		SideEffects: SideEffectsDisabled,
		Redacted:    true,
		TotalCases:  len(files),
		AllPassed:   true,
		Cases:       make([]SuiteCaseResult, 0, len(files)),
	}

	for _, name := range files {
		fullPath := filepath.Join(fixturesDir, name)
		caseRes := evaluateFixtureFile(fullPath, name, policyOverride)
		if caseRes.Passed {
			suite.PassedCases++
		} else {
			suite.FailedCases++
			suite.AllPassed = false
		}
		suite.Cases = append(suite.Cases, caseRes)
	}
	if suite.TotalCases > 0 {
		suite.PassRate = math.Round(float64(suite.PassedCases)/float64(suite.TotalCases)*10000) / 10000
	}
	return suite, nil
}

func evaluateFixtureFile(fullPath, fileName string, policyOverride *ReplayPolicy) SuiteCaseResult {
	res := SuiteCaseResult{
		Name: strings.TrimSuffix(fileName, filepath.Ext(fileName)),
		File: fileName,
	}
	raw, err := os.ReadFile(fullPath)
	if err != nil {
		res.Error = fmt.Sprintf("read fixture: %v", err)
		return res
	}
	var fix EvalFixture
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fix); err != nil {
		res.Error = fmt.Sprintf("parse fixture: %v", err)
		return res
	}
	if fix.Name != "" {
		res.Name = fix.Name
	}
	sideEffects := fix.SideEffects
	if sideEffects == "" {
		sideEffects = SideEffectsDisabled
	}
	policy := fix.Policy
	if policyOverride != nil {
		policy = *policyOverride
	}
	if fix.Bundle.SourceType == "" {
		fix.Bundle.SourceType = "fixture"
	}
	if fix.Bundle.SourceID == "" {
		fix.Bundle.SourceID = res.Name
	}

	report, err := Evaluate(fix.Bundle, sideEffects, policy)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	res.Report = report

	// Verify serialized output size and redaction guarantees.
	reportJSON, err := json.Marshal(report)
	if err != nil {
		res.Error = fmt.Sprintf("marshal report: %v", err)
		return res
	}
	if len(reportJSON) > MaxReportBytes {
		res.Error = fmt.Sprintf("report size %d exceeds %d bytes", len(reportJSON), MaxReportBytes)
		return res
	}
	if !report.Redacted {
		res.Error = "report redacted flag is false"
		return res
	}
	for _, forbidden := range fix.ForbiddenSubstrings {
		if forbidden != "" && bytes.Contains(reportJSON, []byte(forbidden)) {
			res.Error = fmt.Sprintf("redaction leak detected: report contained forbidden substring")
			return res
		}
	}

	// When a CLI --policy override is supplied, pass requires zero failed checks
	// under that candidate policy so regressions fail CI with exit code 1.
	if policyOverride != nil {
		if report.Failed > 0 {
			res.Error = fmt.Sprintf("policy override produced %d failed check(s)", report.Failed)
			return res
		}
		res.Passed = true
		return res
	}

	// Otherwise compare against fixture expectations (default: expect all checks to pass).
	expectAll := true
	if fix.ExpectAllPassed != nil {
		expectAll = *fix.ExpectAllPassed
	}
	if expectAll && report.Failed > 0 {
		res.Error = fmt.Sprintf("expected all checks to pass, got %d failed", report.Failed)
		return res
	}
	if !expectAll && report.Failed == 0 {
		res.Error = "expected policy regression failure, but all checks passed"
		return res
	}
	if len(fix.ExpectFailedChecks) > 0 {
		failedSet := map[string]bool{}
		for _, d := range report.Diffs {
			if !d.Passed {
				failedSet[d.Check] = true
			}
		}
		for _, want := range fix.ExpectFailedChecks {
			if !failedSet[want] {
				res.Error = fmt.Sprintf("expected failed check %q not present", want)
				return res
			}
		}
	}
	res.Passed = true
	return res
}
