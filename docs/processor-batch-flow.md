# How the processor handles a batch

One page to explain, in plain words, what happens between "Kafka gives us messages" and "the parking shows the right number". The code is in [`processor/`](../processor/README.md); the reasoning is in [ADR-0009](decisions/0009-batch-transaction-and-ledger-outcome.md).

## 1. The whole batch, step by step

```mermaid
flowchart TD
    K[("Kafka<br/>parking-events")] -->|"up to 500 messages or 1 s"| A

    A["<b>A. Check each message</b><br/>valid JSON? valid contract?<br/>known parking and sensor? sensible time?"]
    A -->|"unusable"| REJ["Rejected<br/>(goes to the DLQ in step B4)"]
    A -->|"usable"| B1

    subgraph TX ["B. ONE PostgreSQL transaction: all or nothing"]
        direction TB
        B1["<b>B1. Lock</b> the parking rows<br/>nobody else changes them meanwhile"]
        B2["<b>B2. Look up</b> the event IDs already processed<br/>the 'notebook' of seen events"]
        B3["<b>B3. Decide</b> each event, in order<br/>count it, ignore it, flag it, or quarantine it"]
        B4["<b>B4. Write</b> everything<br/>notebook, DLQ rows, alerts, new counts"]
        B5(["<b>COMMIT</b>"])
        B1 --> B2 --> B3 --> B4 --> B5
    end
    REJ --> B4

    B5 --> C["<b>C. ClickHouse</b><br/>one insert for the whole batch<br/>(history for analysis)"]
    C --> D["<b>D. DLQ topic</b><br/>copy of rejected and quarantined messages"]
    D --> E["<b>E. Commit the Kafka offsets</b><br/>'I have finished this batch'"]
    E --> K
```

**If anything crashes before step E**, Kafka sends the same batch again. Step B2 recognises the events already in the notebook, so nothing is counted twice.

## 2. What step B3 decides for one event

```mermaid
flowchart TD
    S(["One event"]) --> D1{"Already in the<br/>notebook?"}
    D1 -->|yes| IGN["IGNORE<br/>count nothing<br/>(a duplicate after reconnection)"]
    D1 -->|no| D2{"Impossible number?<br/>below 0, above capacity,<br/>or a delta that would break the bounds"}
    D2 -->|yes| QUA["QUARANTINE<br/>count unchanged, status INCERTAIN,<br/>critical alert, never in history"]
    D2 -->|no| D3{"Older than 24 h?"}
    D3 -->|yes| STA["STALE<br/>kept in history only,<br/>live count untouched"]
    D3 -->|no| D4{"Occupancy reading<br/>that disagrees with our count?<br/>sudden drop, mismatch, contradiction"}
    D4 -->|yes| ANO["ANOMALY<br/>stored and flagged, status INCERTAIN,<br/>count NOT corrected"]
    D4 -->|no| APP["APPLIED<br/>update the count<br/>(a consistent snapshot also clears INCERTAIN)"]
```

## 3. A small example

The batch contains four messages for Perrache (capacity 1,000, currently 500):

| # | Message | Result |
|---|---|---|
| 1 | `entry A` (+1) | **Applied**: 501 |
| 2 | `entry B` (+1) | **Applied**: 502 |
| 3 | `entry A` again (resent after a reconnection) | **Ignored**: already in the notebook |
| 4 | `snapshot 9999` | **Quarantined**: impossible; the count stays 502, the status becomes `INCERTAIN`, a critical alert is raised |

Written in the single commit: A and B in the notebook, the `9999` event in the DLQ, one critical alert, Perrache at 502 and `INCERTAIN`. The `9999` event is not sent to ClickHouse history.

## 4. Vocabulary

| Word | Meaning |
|---|---|
| Transaction | A group of database writes that either all succeed or all disappear |
| Notebook (ledger) | The `processed_events` table: one row per event ID already handled |
| DLQ | Dead Letter Queue: where unusable or suspicious messages are kept with the reason |
| Offset | Kafka's bookmark. Committing it tells Kafka the batch is fully handled |
| `INCERTAIN` | "We cannot trust the displayed number right now". The interface must never show it as 0 |
