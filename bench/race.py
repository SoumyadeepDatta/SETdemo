"""Race benchmark: N agents race for one claim, repeated for R rounds per
isolation level. Produces the OK / Conflict / Aborted table in the README.

    python bench/race.py                      # 20 rounds x 100 agents, both levels
    python bench/race.py --rounds 50 --agents 200 --isolation repeatable_read

Each round resets the store, creates one claim at version 1 and fires all
agents at it concurrently with claim_ticket(expected_version=1). A round with
more than one OK is a double-claim and is reported (it should never happen).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from state_store import Outcome, PostgresAdapter  # noqa: E402

DSN = os.environ.get(
    "STATE_STORE_DSN", "postgresql://postgres:postgres@localhost:5433/state_store"
)
LEVELS = ("repeatable_read", "read_committed")


async def run_level(isolation: str, rounds: int, agents: int) -> tuple[Counter, int]:
    # One pooled connection per agent, so every agent's transaction is truly concurrent.
    store = PostgresAdapter(DSN, min_size=agents, max_size=agents, isolation=isolation)
    await store.connect()
    totals: Counter = Counter()
    double_claims = 0
    try:
        for _ in range(rounds):
            await store.reset()
            await store.create_claim("HOT", {})
            results = await asyncio.gather(
                *[
                    store.claim_ticket("HOT", f"agent-{i}", expected_version=1)
                    for i in range(agents)
                ]
            )
            counts = Counter(r.outcome for r in results)
            if counts[Outcome.OK] != 1:
                double_claims += 1
            totals.update(counts)
    finally:
        await store.close()
    return totals, double_claims


async def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--rounds", type=int, default=20)
    p.add_argument("--agents", type=int, default=100)
    p.add_argument(
        "--isolation",
        choices=LEVELS,
        action="append",
        help="repeat to pick several; default is all",
    )
    args = p.parse_args()

    print(f"{args.rounds} rounds of {args.agents} agents racing for one claim\n")
    print("| Isolation | OK | Conflict | Aborted | Rounds without exactly one winner |")
    print("|---|---|---|---|---|")
    bad = 0
    for level in args.isolation or LEVELS:
        t, dc = await run_level(level, args.rounds, args.agents)
        bad += dc
        print(
            f"| {level} | {t[Outcome.OK]} | {t[Outcome.CONFLICT]} "
            f"| {t[Outcome.ABORTED]} | {dc} |"
        )
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
