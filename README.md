# Combined Read-Write Memory Store for AI Agents: Phase 1 (Live Store, History, Claim Reservation)

Phase 1 of the MASET697 project (roadmap weeks 1-3): the live ticket board that the claims-office agents read and write, with automatic history and safe claim reservation.

## Run it

```bash
docker compose up -d                 # Postgres 16 on :5432
pip install -r requirements.txt
pytest -v                            # 12 tests
```

To use another Postgres-compatible server (for example a Lakebase instance), set
`STATE_STORE_DSN`. Lakebase has not been tested here.

## What is in this phase

| Piece | Where |
|---|---|
| Claim reservation (compare-and-swap on `version`) | `claim_ticket` / `update_state` in `state_store/postgres_adapter.py` |
| Snapshot isolation | Write path runs `REPEATABLE READ` (configurable) |
| Automatic history (current row plus every past version, with business and recording time) | `claims` + `claim_history`, filled by a trigger in `sql/001_schema.sql` |
| `StateStoreAdapter` interface | `state_store/base.py` |
| Audit reads (as-of queries) | `get_history`, `get_as_of` |

## Design choices worth knowing

- `version` is both the CAS token and the fencing token.
- Leases: a claim has `lease_expires_at`. A slow agent whose lease expired cannot write, and another agent can take over. How long a reservation should last is the fallback study if the sync pipeline is not running by week 6.
- Outcomes are `OK`, `CONFLICT` (clean CAS miss), `ABORTED` (engine serialization failure), `NOT_FOUND`. Keeping `CONFLICT` and `ABORTED` separate shows the cost of retries under each isolation level.
- `update_state(..., release=True)` clears ownership so the next agent (intake, fraud check, adjuster) can claim.

## Measured on a local Postgres 16 (20 rounds of 100 agents racing for one claim)

Reproduce with:

```bash
python bench/race.py                 # --rounds, --agents, --isolation to change the setup
```

| Isolation | OK (won the claim) | Conflict (lost the race) | Aborted (cancelled by database) |
|---|---|---|---|
| Strict: `repeatable_read` | 20 | 111 | 1869 |
| Relaxed: `read_committed` | 20 | 1980 | 0 |

These are the figures in the first-review deck (slide 27). Exactly one agent won every round in both settings, so no ticket was handled twice; the script exits non-zero if any round has a different count. Claim ownership is safe either way; only the cost of retries differs. Under the strict setting most losers are cancelled by the database instead of seeing a clean miss.

The OK and `read_committed` columns are deterministic. The `repeatable_read` split between Conflict and Aborted depends on timing (whether a loser took its snapshot before or after the winner committed), so it moves between runs: three reruns with `bench/race.py` gave 1781, 1865 and 1954 aborts out of 1980 losers.

## Not in Phase 1

- Phase 2 (weeks 4-6): per-customer counters raised by the database, the sync pipeline (Debezium, Kafka, Delta Lake) and the report room with stamped figures.
- Phase 3 (weeks 7-9): fact catalogue, approval forms, the approval guard, the four compared methods and the reference checker.
- Phase 4 (weeks 10-12): LangGraph and CrewAI agent teams on synthetic claims data, and the full experiment runs.
- Redis and DynamoDB as speed reference points.
- Retroactive corrections (`tx_to` is reserved but never closed).
