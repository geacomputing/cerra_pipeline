"""Generate and register inclusive CERRA date blocks from the pipeline configuration.

Marco Miani - The Cyprus Institute - 2026
"""

import json
import argparse
from pathlib import Path
from datetime import date, timedelta
from dateutil.relativedelta import relativedelta

from database import register_block

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config.json"


def generate_blocks(config):
    """Yield date ranges capped at the configured end of the period."""
    period = config["period"]

    # Convert the JSON dates before performing calendar arithmetic.
    start = date.fromisoformat(period["start_date"])
    end = date.fromisoformat(period["end_date"])
    size = period["block_size"]
    unit = period["block_unit"]

    # Reject invalid sizes and unsupported calendar units before generating ranges.
    if size <= 0 or start > end:
        raise ValueError("Invalid period configuration")

    if unit not in ("days", "weeks", "months"):
        raise ValueError(f"Invalid block unit: {unit}")

    # Convert an exclusive end date to the inclusive convention used by the database.
    if not period["end_date_inclusive"]:
        end -= timedelta(days=1)

    # Use calendar intervals so month-sized blocks follow actual month boundaries.
    delta = relativedelta(**{unit: size})

    while start <= end:
        next_start = start + delta
        # The next block starts on the day after this inclusive end.
        block_end = min(next_start - timedelta(days=1), end)

        yield start, block_end

        start = next_start


def main():
    """Print the generated ranges and register them when requested."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    with CONFIG_PATH.open() as f:
        config = json.load(f)

    blocks = list(generate_blocks(config))

    # Print the complete plan even when database registration is disabled.
    for i, (start, end) in enumerate(blocks, 1):
        print(f"Block {i:04d}: {start} -> {end}")

        if args.apply:
            register_block(start, end)

    print(f"\nTotal blocks: {len(blocks)}")
    print("Mode:", "APPLY" if args.apply else "DRY RUN")


if __name__ == "__main__":
    main()
