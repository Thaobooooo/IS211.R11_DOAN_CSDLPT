"""Generate synthetic multi-source ETL dataset (JSONL) for TGBEM training & evaluation."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.producers.fault_injector import generate_batch_events  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate synthetic ETL dataset")
    parser.add_argument("--num-events", type=int, default=12000)
    parser.add_argument("--anomaly-rate", type=float, default=0.18)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--output",
        default=str(ROOT_DIR / "data" / "synthetic" / "etl_dataset.jsonl"),
    )
    args = parser.parse_args()

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    events = generate_batch_events(
        num_events=args.num_events,
        anomaly_rate=args.anomaly_rate,
        seed=args.seed,
    )

    fault_counts: Counter[str] = Counter()
    site_counts: Counter[str] = Counter()
    with output_path.open("w", encoding="utf-8") as f:
        for ev in events:
            f.write(ev.to_json() + "\n")
            fault_counts[ev.anomaly_type_gt] += 1
            site_counts[ev.source_id] += 1

    summary = {
        "num_events": len(events),
        "anomaly_rate_target": args.anomaly_rate,
        "anomaly_rate_actual": round(
            sum(v for k, v in fault_counts.items() if k != "normal") / len(events), 4
        ),
        "fault_counts": dict(fault_counts),
        "site_counts": dict(site_counts),
        "output_path": str(output_path),
    }
    summary_path = output_path.with_name(f"{output_path.stem}_summary.json")
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"Generated {len(events)} events -> {output_path}")
    print(f"Summary -> {summary_path}")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
