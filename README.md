# Event-driven inventory monitoring

## Stockout history

Open [Stockout history](http://127.0.0.1:8769/?page=analysis) after starting the portal below.
Event-time reconstruction from zero opening stock. Ties use event ID. A recovered balance can hide a prior shortage. The chart summarizes the snapshot; filters narrow the table and CSV export.
Run `python3 -m unittest test_decisions test_key_audit` for regression checks.

## Investigate record quality

Run `python3 portal.py` and open [Key audit](http://127.0.0.1:8769/?page=audit).
The audit checks **event_id** in the events snapshot, not the entire upstream history.
Open **Replay lab** to compare a retry, a conflicting update and an incomplete key without changing source data.
Run `python3 -m unittest test_key_audit` to verify the rules.

```mermaid
flowchart LR
    A[events snapshot] --> B{Complete key?}
    B -->|No| C[Missing key]
    B -->|Yes| D{Seen before?}
    D -->|No| E[Keep reference]
    D -->|Yes| F[Compare fields]
    F --> G[Replay or conflict]
```

## Interactive analytics application

Launch the full multi-page workspace with `python3 portal.py`, then open http://127.0.0.1:8769. See [PORTAL.md](PORTAL.md) for setup, data sources, and controls.

Independent, AI-assisted portfolio project using synthetic events. Inventory services deliver repeated and out-of-order stock movements; the consumer must preserve correct totals and identify data issues.

```mermaid
flowchart LR
 A[Kafka topic or local JSONL] --> B[Validate and normalize]
 B --> C[Deduplicate by event ID]
 C --> D[SQLite event ledger]
 B --> Q[Quarantine]
 C --> Q
 D --> E[Hourly event-time metrics]
 D --> F[Current inventory and alerts]
```

## Run
Python 3.10+; the local replay uses only the standard library.
```bash
python pipeline.py
python -m unittest -v
```
The fixture produces five accepted events, one replayed event and two rejected records; DAL A10 has 30 units, HOU B20 has -2 and is flagged. Rerunning does not change stock.
The generated `inventory.csv` is suitable for a BI tool.

## Kafka integration
Install `requirements-kafka.txt`, create the inventory topic in an authorized Kafka cluster, then publish the JSON lines as messages. Run:
```bash
python pipeline.py --kafka-brokers localhost:9092 --topic inventory
```
The optional Kafka adapter commits after database writes. Local tests exercise the same ingestion core; a real broker was not available for integration testing. For production use TLS/SASL, a shared durable store, schema registry, partition-aware offset handling, DLQ monitoring and deployment-level fault recovery. SQLite is a single-consumer demonstration; manual commits are not a claim of end-to-end exactly-once processing. Events arriving late update event-time aggregates. Conflicting IDs are quarantined rather than silently applied.

## Interview discussion
Explain at-least-once delivery, event-time vs ingestion-time windows, immutable events, idempotency and reconciliation. Review the code before presenting. These are synthetic results, not employment achievements.
