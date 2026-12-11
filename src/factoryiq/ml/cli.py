"""Command-line entry point for model training and machine risk scoring."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Train the FactoryIQ failure-risk model or score recent sensor data."
    )
    commands = parser.add_subparsers(dest="command", required=True)

    train = commands.add_parser("train", help="train, evaluate, and save the synthetic model")
    train.add_argument(
        "--model-path",
        type=Path,
        default=Path("artifacts/failure-risk-model.joblib"),
    )
    train.add_argument("--metrics-path", type=Path)
    train.add_argument("--samples", type=int, default=10_000)
    train.add_argument("--seed", type=int, default=42)

    score = commands.add_parser("score", help="score recent sensor windows into PostgreSQL")
    score.add_argument(
        "--model-path",
        type=Path,
        default=Path("artifacts/failure-risk-model.joblib"),
    )
    score.add_argument("--window-minutes", type=int, default=60)
    score.add_argument("--minimum-records", type=int, default=5)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "train":
        from factoryiq.ml.training import train_and_save_model

        result = train_and_save_model(
            args.model_path,
            metrics_path=args.metrics_path,
            sample_count=args.samples,
            seed=args.seed,
        )
        print(json.dumps(result, indent=2, sort_keys=True))
        return

    from factoryiq.ml.scoring import score_machines

    results = score_machines(
        model_path=args.model_path,
        window_minutes=args.window_minutes,
        minimum_records=args.minimum_records,
    )
    print(json.dumps({"scored_machines": len(results), "scores": results}, indent=2))


if __name__ == "__main__":
    main()
