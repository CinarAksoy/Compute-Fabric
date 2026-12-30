"""Unit tests for compute_fabric.checkpoint cooperative checkpoint helper."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compute_fabric import IntegrityError, ValidationError
from compute_fabric.checkpoint import (
    EXIT_CODE_CHECKPOINTED,
    CheckpointHelper,
    batch_input_digest,
    batch_reference_digest,
    prepare_layout,
    safe_path,
    verify_final_output,
    verify_manifest,
)


class CheckpointHelperTests(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.ws = Path(self._td.name).resolve()

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_checkpoint_pause_resume_and_digest_matches_go_reference(self) -> None:
        # Known Go reference digest for batch 10000 verified in Steps 6, 12, 16, and 17.
        self.assertEqual(
            batch_reference_digest(10000),
            "212d800df4aa99af9f2399a6817d080fd2fec920f8d6d83e804626926a9aba60",
        )
        self.assertEqual(EXIT_CODE_CHECKPOINTED, 75)

        l1 = prepare_layout(self.ws, "J10", "A1")
        h1 = CheckpointHelper.open(
            l1.job_dir, "J10", "A1", "W1", 10000, l1.request_file, l1.stage_dir
        )

        def trigger_at_4500(rid: int) -> None:
            if rid == 4500:
                Path(l1.request_file).write_text("MANUAL", encoding="utf-8")

        s1 = h1.run(on_record=trigger_at_4500)
        self.assertEqual(s1.status, "CHECKPOINTED")
        self.assertEqual(s1.processed_records, 4500)
        self.assertEqual(s1.generation, 1)

        m, dig, total_bytes = verify_manifest(
            l1.job_dir,
            "manifests",
            s1.manifest_file,
            job_id="J10",
            device_id="W1",
            total_records=10000,
            input_digest=batch_input_digest(10000),
            manifest_digest=s1.manifest_digest,
            generation=1,
            processed_records=4500,
        )
        self.assertEqual(dig, s1.manifest_digest)
        self.assertGreater(total_bytes, 0)
        self.assertEqual(len(m.segments), 1)

        # Resume on A2 and complete 4501..10000
        l2 = prepare_layout(self.ws, "J10", "A2")
        h2 = CheckpointHelper.open(
            l2.job_dir,
            "J10",
            "A2",
            "W1",
            10000,
            l2.request_file,
            l2.stage_dir,
            resume_manifest=s1.manifest_file,
            resume_digest=s1.manifest_digest,
            resume_generation=1,
        )
        s2 = h2.run()
        self.assertEqual(s2.status, "COMPLETED")
        self.assertEqual(s2.processed_records, 10000)
        self.assertEqual(s2.output_digest, batch_reference_digest(10000))
        fm, out_dig = verify_final_output(
            l2.job_dir,
            job_id="J10",
            device_id="W1",
            total_records=10000,
            input_digest=batch_input_digest(10000),
        )
        self.assertEqual(len(fm.segments), 2)
        self.assertEqual(out_dig, batch_reference_digest(10000))

    def test_tampered_segment_and_traversal_rejected(self) -> None:
        l1 = prepare_layout(self.ws, "J11", "A1")
        h1 = CheckpointHelper.open(
            l1.job_dir, "J11", "A1", "W1", 200, l1.request_file, l1.stage_dir
        )
        s1 = h1.run(on_record=lambda r: Path(l1.request_file).write_text("MANUAL") if r == 100 else None)
        self.assertEqual(s1.status, "CHECKPOINTED")

        # Tamper with segment byte -> verify_manifest must fail closed with IntegrityError.
        seg_files = list(Path(l1.segments_dir).glob("seg-*.dat"))
        self.assertEqual(len(seg_files), 1)
        orig = seg_files[0].read_bytes()
        seg_files[0].write_bytes(b"X" + orig[1:])
        with self.assertRaises(IntegrityError):
            verify_manifest(l1.job_dir, "manifests", s1.manifest_file, manifest_digest=s1.manifest_digest)

        # Path traversal must be rejected.
        for bad in ["../escape", "a/b", "a\\b", "..", ""]:
            with self.assertRaises(ValidationError):
                safe_path(l1.manifests_dir, bad)

    def test_cross_device_restore_and_source_device_binding(self) -> None:
        # W1 produces gen-1 checkpoint at record 400 of 1000.
        l1 = prepare_layout(self.ws, "J12", "A1")
        h1 = CheckpointHelper.open(
            l1.job_dir, "J12", "A1", "W1", 1000, l1.request_file, l1.stage_dir
        )
        s1 = h1.run(on_record=lambda r: Path(l1.request_file).write_text("MANUAL") if r == 400 else None)
        self.assertEqual(s1.status, "CHECKPOINTED")
        self.assertEqual(s1.processed_records, 400)

        # Mismatched source_device_id ("W3") and omitted source_device_id on W2 must fail.
        l_bad = prepare_layout(self.ws, "J12", "A2")
        with self.assertRaises(IntegrityError):
            CheckpointHelper.open(
                l_bad.job_dir,
                "J12",
                "A2",
                "W2",
                1000,
                l_bad.request_file,
                l_bad.stage_dir,
                resume_manifest=s1.manifest_file,
                resume_digest=s1.manifest_digest,
                resume_generation=1,
                source_device_id="W3",
            )
        with self.assertRaises(IntegrityError):
            CheckpointHelper.open(
                l_bad.job_dir,
                "J12",
                "A2",
                "W2",
                1000,
                l_bad.request_file,
                l_bad.stage_dir,
                resume_manifest=s1.manifest_file,
                resume_digest=s1.manifest_digest,
                resume_generation=1,
            )

        # W2 restores with source_device_id="W1" and completes; final manifest is stamped "W2".
        l2 = prepare_layout(self.ws, "J12", "A3")
        h2 = CheckpointHelper.open(
            l2.job_dir,
            "J12",
            "A3",
            "W2",
            1000,
            l2.request_file,
            l2.stage_dir,
            resume_manifest=s1.manifest_file,
            resume_digest=s1.manifest_digest,
            resume_generation=1,
            source_device_id="W1",
        )
        self.assertEqual(h2.start_record, 401)
        self.assertEqual(h2.device_id, "W2")
        self.assertEqual(h2.source_device_id, "W1")
        s2 = h2.run()
        self.assertEqual(s2.status, "COMPLETED")
        self.assertEqual(s2.output_digest, batch_reference_digest(1000))

        fm, out_dig = verify_final_output(
            l2.job_dir,
            job_id="J12",
            device_id="W2",
            total_records=1000,
            input_digest=batch_input_digest(1000),
        )
        self.assertEqual(fm.device_id, "W2")
        self.assertEqual(out_dig, batch_reference_digest(1000))
        self.assertEqual(len(fm.segments), 2)


if __name__ == "__main__":
    unittest.main()
