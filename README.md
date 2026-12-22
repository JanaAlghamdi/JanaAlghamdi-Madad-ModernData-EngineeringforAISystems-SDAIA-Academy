# Order Event Mini-Lakehouse

An end-to-end data engineering project that transforms synthetic order and shipment events into reliable, traceable, point-in-time features using PySpark, Delta Lake and Spark Structured Streaming.

**Developer:** Jana Alghamdi  
**Training program:** Madad – Modern Data Engineering for AI Systems (AE306), SDAIA Academy  
**Notebook:** [Executed project notebook](notebooks/JanaAlghamdi_Maded_Modern_Data_Engineering_for_Artificial_Intelligence_Systems.ipynb)

## Project Overview

The fulfillment team needs reliable shipment information at a specific point in time, without duplicated, invalid or late-arriving events distorting historical results. This project implements a Medallion Lakehouse that preserves raw events, validates them and publishes daily order features for fulfillment analytics and future late-shipment prediction. It prepares AI-ready data; it does not train or deploy a machine learning model.

## Key Results

```mermaid
flowchart TD
    A["BRONZE · 17 arrivals"] --> B["SILVER · 12 unique events"]
    A --> C["QUARANTINE · 3 arrivals"]
    A --> D["REPLAY AUDIT · 2 arrivals"]
    B --> E["GOLD · 5 daily snapshots"]
    classDef bronze fill:#F4E5D5,stroke:#B66D3D,color:#512D17
    classDef silver fill:#DBF3F2,stroke:#087F83,color:#134548
    classDef reject fill:#FDE8E9,stroke:#B7454E,color:#742933
    classDef replay fill:#FFF1D8,stroke:#CE7D15,color:#754B0C
    classDef gold fill:#FFF2C3,stroke:#BA8A14,color:#624A0C
    class A bronze
    class B silver
    class C reject
    class D replay
    class E gold
```

```mermaid
pie showData
    title Final arrival reconciliation (17 arrivals)
    "Unique Silver events" : 12
    "Quarantined arrivals" : 3
    "Exact replays" : 2
```

All three days completed with the expected pipeline reconciliation results in the executed notebook.

| Metric | Day 2 — Batch | Day 3 — Batch + streaming |
| --- | ---: | ---: |
| Bronze arrivals | 12 | **17** |
| Unique Silver events | 9 | **12** |
| Quarantined arrivals | 2 | **3** |
| Exact replays | 1 | **2** |
| Gold snapshots | 5 | **5** |

**Final reconciliation:** 17 arrivals = 12 unique events + 3 quarantined arrivals + 2 replays.

Day 1 also verified three distinct valid CREATED orders (O1, O2 and O3) on 10 November.

| Verification | Observed result |
| --- | --- |
| ETL vs. ELT and persistent Bronze read | PASS |
| Gold uniqueness, warehouse join and strict cutoff | PASS |
| Bad-contract rejection and targeted backfill | PASS |
| Stream input | 2 + 3 new rows |
| Same-checkpoint rerun | 0 additional rows |
| Batch vs. streaming Silver and Gold | MATCH |
| Bulk vs. single-order features | MATCH |

The executed Day 3 quality report also recorded 2 events occurring before 09:00 but arriving at or after 09:00, a maximum arrival delay of 70 minutes and a transformation time of 55.72 seconds. Streaming ingestion took 3.25 seconds in the recorded run. These timings describe a small teaching fixture, not production performance.

<details>
<summary>View the recorded Day 3 quality report</summary>

```json
{
  "bronze": 17,
  "silver_unique": 12,
  "quarantined": 3,
  "replays": 2,
  "gold_rows": 5,
  "latest_arrival_utc": "2026-11-11T08:59:00Z",
  "late_or_equal_at_09": 2,
  "max_arrival_delay_minutes": 70.0,
  "transform_wall_seconds": 55.72,
  "batch_stream_match": true,
  "bulk_single_match": true
}
```

</details>

### Final point-in-time Gold snapshots

```mermaid
flowchart LR
    A["E15 occurred 08:55"] --> B["09:00 UTC cutoff"]
    B --> C["E15 arrived 10:05"]
    C --> D["Valid in Silver"]
    C --> E["Excluded from 09:00 Gold"]
    classDef neutral fill:#E5F0F3,stroke:#527C89,color:#183D48
    classDef cutoff fill:#FDE8E9,stroke:#B7454E,color:#742933
    classDef valid fill:#DBF3F2,stroke:#087F83,color:#134548
    class A,C neutral
    class B,E cutoff
    class D valid
```

**5 eligible snapshots · 4 shipped · 0 delivered by the daily cutoff.**

| Snapshot date | Order | Known events | Shipped | Delivered |
| --- | --- | ---: | ---: | ---: |
| 2026-11-10 | O1 | 2 | 1 | 0 |
| 2026-11-10 | O2 | 2 | 1 | 0 |
| 2026-11-10 | O3 | 1 | 0 | 0 |
| 2026-11-11 | O4 | 2 | 1 | 0 |
| 2026-11-11 | O5 | 2 | 1 | 0 |

The reconciliation assertions verified the five rows above. A value of 1 means the event was known by the snapshot under the strict cutoff; 0 means it was not. The diagrams are rendered directly from Markdown and summarize the observed notebook results.

## Technical Architecture

```mermaid
flowchart TD
    A["Initial JSONL batch"] --> B["Bronze: raw payload + source file"]
    S["New JSONL files"] --> T["Structured Streaming + checkpoint"]
    T --> B
    B --> V["Validate and classify"]
    V --> C["Silver: unique valid events"]
    V --> Q["Quarantine: rejected arrivals"]
    V --> R["Audit: exact replays"]
    C --> G["Business quality gate"]
    G --> H["Gold: daily snapshots at 09:00 UTC"]
    H --> U["Fulfillment analytics / future ML"]
```

| Layer | Purpose and grain |
| --- | --- |
| Bronze | One row per arrival, retaining the original JSON and source filename. |
| Silver | One row per event ID, retaining the earliest valid arrival. |
| Quarantine | One row per rejected arrival, with its rejection reason. |
| Replay audit | One row per exact replay, without duplicating Silver events. |
| Gold | One row per eligible order and snapshot date. |

## Dataset and Data Contract

The dataset consists of synthetic JSONL order events: 12 initial arrivals and 5 streamed arrivals. No real customer or order data is used.

- `order_id` identifies an order; `event_id` identifies a business event; `arrival_id` identifies each arrival.
- `event_time` records when an event occurred, while `arrival_time` records when it became available.
- Accepted event types are CREATED, SHIPPED and DELIVERED. Valid warehouse codes are N (North) and S (South).
- The contract checks required identifiers, valid timestamps and their ordering, event types, warehouses, and repeated or conflicting event IDs.

Both event time and arrival time must be **strictly before 09:00 UTC** to be included in a snapshot. Gold contains order age, known event count, shipment and delivery indicators, and warehouse labels. Only orders created on their snapshot date and known before the cutoff are eligible.

## Implementation and Verification

### Day 1 — Batch ingestion

Loaded all 12 arrivals into Delta Bronze while preserving raw JSON payloads and source filenames. ETL and ELT returned the same three order IDs, and a new Spark session successfully read the persisted Bronze table.

### Day 2 — Validate and publish

Produced 9 unique Silver events, 2 quarantined arrivals, 1 replay and 5 Gold snapshots. E06 was excluded from its Gold snapshot because it arrived exactly at 09:00 UTC.

A deliberate delivery-before-shipment record for O1 triggered the business quality gate. The rejected write preserved the Gold version. Only the 10 November snapshot was rebuilt from trusted Silver using Delta `replaceWhere`; the prior version was readable and 11 November remained unchanged.

### Day 3 — Stream and reconcile

Used Spark Structured Streaming to ingest two files containing 2 and 3 arrivals into Bronze. Reprocessing with the same checkpoint added zero rows. The reused validation and Gold feature logic matched an independent batch read of the complete input corpus, and bulk and individual order features matched for O2 and O5.

| Arrival | Outcome | Reason |
| --- | --- | --- |
| A11 | Quarantine | Missing event ID |
| A12 | Quarantine | Unknown event type |
| A17 | Quarantine | Unknown warehouse |
| A10 | Replay audit | Exact replay of E02 |
| A16 | Replay audit | Exact replay of E04 |

A16 must not add a second Silver event because its business payload matches the existing event E04. E15 occurred at 08:55 but arrived at 10:05, so it remains valid in Silver yet cannot appear in O2's 09:00 Gold snapshot. E14 arrived at 08:59 on 11 November and correctly updated O5 to two known events and shipped = 1.

**Verification evidence:** See the saved outputs under Day 1 Steps 1–2, Day 2 Steps 1–3, and Day 3 Steps 1–2 in the [notebook](notebooks/JanaAlghamdi_Maded_Modern_Data_Engineering_for_Artificial_Intelligence_Systems.ipynb). All three daily sections have captured outputs. The separate Technical Self-check has no saved output yet; its score is not claimed here. A separate clean-runtime verification record has not been captured.

## Technology Stack

- **Python / PySpark 4.0.1** — data processing and feature calculation.
- **Delta Lake 4.0.0** — storage, MERGE, version history and targeted backfill.
- **Spark Structured Streaming** — checkpoint-based incremental file ingestion.
- **Google Colab (CPU)** — execution; **Git/GitHub** — version control.

Spark and Delta versions are confirmed by the notebook's Setup output.

## Quick Start

1. Open the [project notebook](notebooks/JanaAlghamdi_Maded_Modern_Data_Engineering_for_Artificial_Intelligence_Systems.ipynb) and load it in [Google Colab](https://colab.research.google.com/) using a CPU runtime.
2. Run both Setup code cells in order and wait for `Setup OK • Spark 4.0.1 • Delta 4.0.0 • UTC`.
3. Run Day 1, Day 2 and Day 3 sequentially.
4. Run the Technical Self-check after reconciliation in the same runtime and review the report.

Setup needs internet access to install dependencies and fetch Delta JARs; no API key, GPU, Docker or paid service is required. A fresh runtime discards temporary tables and the checkpoint, so rerun Setup and all days. In the same runtime, retain the checkpoint and unchanged files to reproduce the zero-new-rows ingestion test.

## Repository Structure

```text
.
├── README.md
└── notebooks/
    └── JanaAlghamdi_Maded_Modern_Data_Engineering_for_Artificial_Intelligence_Systems.ipynb
```

The notebook generates its synthetic source files, Delta tables and stream checkpoint during execution. Runtime data directories and checkpoints are not intended for version control.

## Limitations

- Small synthetic teaching dataset, not production order data.
- Bounded file-based streaming, not a production broker or latency SLA.
- Bronze has no watermark to preserve late arrivals for auditing; Gold enforces the historical cutoff.
- Production use would need durable storage, orchestration, monitoring and access controls. Model training and deployment are future work.

## Training Program Attribution

Completed as part of **Madad – Modern Data Engineering for AI Systems (AE306)**, SDAIA Academy, December 2026.

[**SDAIA Academy on GitHub**](https://github.com/SDAIAAcademy)

