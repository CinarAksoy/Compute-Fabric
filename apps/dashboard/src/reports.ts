import type { GoTestReport } from './types';

export type ParsedReport = { ok: true; report: GoTestReport } | { ok: false; message: string };

type Failure = NonNullable<GoTestReport['failures']>[number];

const MAX_FAILURES = 200;

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

// Workload-controlled values become plain strings so React never receives an
// object or array as a child, whatever shape the report claims.
function text(v: unknown): string | undefined {
  if (v === undefined || v === null) return undefined;
  if (typeof v === 'string') return v;
  if (typeof v === 'number' || typeof v === 'boolean') return String(v);
  try {
    return JSON.stringify(v);
  } catch {
    return undefined;
  }
}

function count(v: unknown): number {
  return typeof v === 'number' && Number.isFinite(v) && v >= 0 ? Math.floor(v) : 0;
}

function optionalNumber(v: unknown): number | undefined {
  return typeof v === 'number' && Number.isFinite(v) ? v : undefined;
}

function parseFailure(v: unknown): Failure | null {
  if (!isObject(v)) return null;
  return {
    package: text(v.package) ?? '(unknown package)',
    test: text(v.test),
    kind: text(v.kind) ?? 'UNKNOWN',
    elapsed_seconds: optionalNumber(v.elapsed_seconds),
    source_file: text(v.source_file),
    source_line: optionalNumber(v.source_line),
    expected: text(v.expected),
    actual: text(v.actual),
    message: text(v.message),
    output: text(v.output) ?? '',
    truncated: v.truncated === true,
  };
}

// parseGoTestReport validates an untrusted test-report.json preview. A
// truncated preview or malformed JSON yields a message instead of a crash.
export function parseGoTestReport(content: string, previewTruncated: boolean): ParsedReport {
  if (previewTruncated) {
    return {
      ok: false,
      message: 'test-report.json is larger than the 64 KiB preview limit; download the artifact to inspect it.',
    };
  }
  let raw: unknown;
  try {
    raw = JSON.parse(content);
  } catch {
    return { ok: false, message: 'test-report.json is malformed or truncated JSON; download the artifact to inspect it.' };
  }
  if (!isObject(raw) || typeof raw.classification !== 'string') {
    return { ok: false, message: 'test-report.json does not match the expected report structure.' };
  }
  const report: GoTestReport = {
    schema_version: count(raw.schema_version),
    classification: raw.classification,
    untrusted_output_notice: text(raw.untrusted_output_notice),
    actionable_summary: text(raw.actionable_summary),
  };
  if (isObject(raw.summary)) {
    const s = raw.summary;
    report.summary = {
      packages_total: count(s.packages_total),
      packages_passed: count(s.packages_passed),
      packages_failed: count(s.packages_failed),
      tests_total: count(s.tests_total),
      tests_passed: count(s.tests_passed),
      tests_failed: count(s.tests_failed),
      tests_skipped: count(s.tests_skipped),
    };
  }
  if (Array.isArray(raw.failures)) {
    report.failures = raw.failures
      .slice(0, MAX_FAILURES)
      .map(parseFailure)
      .filter((f): f is Failure => f !== null);
  }
  return { ok: true, report };
}
