"""Runnable cooperative-checkpoint training example for Compute Fabric.

Run with Docker Compose or `fabric up`:
    fabric run --dir examples --download-out ./results --checkpoint --migratable -- python train_checkpointed.py

If you move the mouse on a Windows idle-only Worker or run `fabric pause <job-id> --checkpoint`,
UserCheckpoint saves the current NumPy weights and epoch to $FABRIC_CHECKPOINT_STATE_DIR,
exits with code 75, and resumes from the exact epoch when the Worker is idle again.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import numpy as np
from compute_fabric.checkpoint import UserCheckpoint


def build_dataset(seed: int, samples: int = 512, features: int = 8) -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    x = rng.normal(0.0, 1.0, size=(samples, features))
    true_w = np.linspace(-1.5, 2.0, features)
    noise = rng.normal(0.0, 0.05, size=samples)
    y = x @ true_w + 0.5 + noise
    return x, y


def main() -> int:
    parser = argparse.ArgumentParser(description="Cooperative checkpointing training demo")
    parser.add_argument("--epochs", type=int, default=20, help="Total training epochs")
    parser.add_argument("--lr", type=float, default=0.08, help="Learning rate")
    parser.add_argument("--step-delay", type=float, default=0.25, help="Seconds to sleep per epoch for demo visibility")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    args = parser.parse_args()

    x, y = build_dataset(args.seed)
    ckpt = UserCheckpoint.from_env()

    start_epoch = 0
    weights = np.zeros(x.shape[1], dtype=np.float64)
    bias = 0.0
    resumed = False

    saved = ckpt.load_json("state.json")
    if isinstance(saved, dict):
        start_epoch = int(saved.get("epoch", 0))
        weights = np.array(saved.get("weights", weights.tolist()), dtype=np.float64)
        bias = float(saved.get("bias", 0.0))
        resumed = True
        print(
            f"[resume] Loaded checkpoint at epoch {start_epoch}/{args.epochs} (last_loss={saved.get('loss', 'n/a')})",
            flush=True,
        )
    else:
        print(f"[start] Training linear model for {args.epochs} epochs (checkpoint_enabled={ckpt.enabled})", flush=True)

    loss = float("nan")
    for epoch in range(start_epoch + 1, args.epochs + 1):
        preds = x @ weights + bias
        err = preds - y
        loss = float(np.mean(err ** 2))
        grad_w = (2.0 / len(x)) * (x.T @ err)
        grad_b = float(2.0 * np.mean(err))
        weights -= args.lr * grad_w
        bias -= args.lr * grad_b

        print(f"epoch {epoch:02d}/{args.epochs} | mse_loss={loss:.6f} | bias={bias:.4f}", flush=True)

        if args.step_delay > 0:
            time.sleep(args.step_delay)

        if ckpt.enabled and ckpt.should_checkpoint() and epoch < args.epochs:
            print(f"[checkpoint] Saving state at epoch {epoch}/{args.epochs} and exiting cleanly...", flush=True)
            ckpt.save_json_and_exit(
                {
                    "epoch": epoch,
                    "loss": loss,
                    "weights": weights.tolist(),
                    "bias": bias,
                },
                filename="state.json",
                step=epoch,
                total_steps=args.epochs,
            )

    summary = {
        "epochs": args.epochs,
        "final_mse_loss": loss,
        "bias": bias,
        "weights": [round(float(v), 6) for v in weights],
        "resumed": resumed,
    }
    out_dir = os.environ.get("FABRIC_OUTPUT_DIR", "").strip()
    if out_dir:
        out_path = Path(out_dir) / "metrics.json"
        out_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(f"[done] Wrote {out_path.name} (final_mse_loss={loss:.6f})", flush=True)
    else:
        print(f"[done] Training complete (final_mse_loss={loss:.6f})", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
