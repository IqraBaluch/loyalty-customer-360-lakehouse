# Build notes: Steps 01–04

What was built, why each decision was made, and the questions it answers.
Every number here comes from a real run of the notebooks.

---

## Step 01 · Setup

**Goal:** a governed home for the project in Databricks, connected to GitHub.

**What was built**
- Databricks Free Edition workspace (serverless compute), linked to GitHub through the Databricks GitHub app, scoped to this one repo.
- A Databricks Git folder, so notebooks are committed and pushed straight from Databricks.
- Unity Catalog objects, created by `notebooks/00_setup`:

```
loyalty                      # catalog: one per project
├── bronze                   # raw, append-only tables
│   └── landing (volume)     # /Volumes/loyalty/bronze/landing/
├── silver                   # cleaned, deduplicated, historized
├── gold                     # business-ready tables
└── ops                      # operational data
    └── checkpoints (volume) # /Volumes/loyalty/ops/checkpoints/
```

**Decisions**
| Decision | Why |
|---|---|
| One schema per medallion layer | Access can be granted per layer (analysts only see gold). The name shows the data's quality. A mistake in bronze can't overwrite gold. |
| Volumes for files | A volume holds files, a table holds rows. Both are governed by Unity Catalog. |
| `IF NOT EXISTS` everywhere | Safe to re-run (idempotent). |
| GitHub app instead of a personal token | Access is scoped to one repo and no long-lived secret is stored. |

**Names to remember**
- Schema: 2 parts, `loyalty.bronze`. Table: 3 parts, `loyalty.bronze.bookings_raw`.
- Volume path follows the same order: `/Volumes/<catalog>/<schema>/<volume>/`.

---

## Step 02 · Synthetic data

**Goal:** realistic airline loyalty data that is messy on purpose, delivered in batches like real feeds.

**What was built** (`notebooks/01_generate_data`)
- 4 sources, one landing folder each:

| Folder | Format | One row is | Batch 1 | Batch 2 |
|---|---|---|---|---|
| `members/` | CSV | a loyalty member | 100 | 22 |
| `bookings/` | CSV | a ticket bought | 300 | 109 |
| `miles_transactions/` | CSV | miles earned or redeemed | 328 | 112 |
| `web_events/` | JSON Lines | a click on the website | 500 | 200 |

- Batch 2 contains 7 planted problems:

| # | Problem | Handled by |
|---|---|---|
| 1 | 10 members move up a tier | SCD2 history (Step 05) |
| 2 | 3 members re-sent with identical data | deduplication |
| 3 | 3 people re-register with a new ID, the same email in capitals and a shortened name | identity map (Step 05) |
| 4 | a member with no `member_id` | quarantine |
| 5 | 5 bookings re-sent exactly | deduplication |
| 6 | a booking from 15 Nov arriving late | incremental load |
| 7 | a negative fare, a booking with no member, a flight before its booking | quarantine |

**Decisions**
| Decision | Why |
|---|---|
| `rng = random.Random(42)`, not `random.seed(42)` | The global generator is shared, and other code on Databricks moved it, so runs differed. A dedicated generator makes every run identical. |
| One folder per table | Auto Loader reads one folder per table and expects one schema per folder. |
| CSV for database extracts, JSON for web events | That's what these sources really send. Delta stores everything as Parquet underneath. |
| Sources send current state only | The pipeline builds history (SCD2). A source doesn't send old versions. |
| `booked_at` and `flight_date` kept separate | "December revenue" and "December flights" are different questions. |
| Web events have only an email | Real trackers often don't know the member ID, which is why an identity map is needed. |

---

## Step 03 · Bronze with Auto Loader

**Goal:** load every landing file into Delta exactly once, however often the job runs.

**What was built** (`notebooks/02_bronze_ingest`)

| Table | Rows |
|---|---|
| `loyalty.bronze.members_raw` | 122 |
| `loyalty.bronze.bookings_raw` | 409 |
| `loyalty.bronze.miles_transactions_raw` | 440 |
| `loyalty.bronze.web_events_raw` | 700 |

- One function, `ingest_to_bronze(table, file_format)`, handles all 4 sources.
- **Proof of incremental loading:** a second run added 0 rows.

**How it works**
- `cloudFiles` (Auto Loader) reads only files it hasn't seen.
- The **checkpoint** in `/Volumes/loyalty/ops/checkpoints/bronze_<table>` records every processed file.
- `trigger(availableNow=True)` loads everything new, then stops (batch-style, serverless-friendly).
- Every data column stays text. Each row gets `_source_file` (from `_metadata.file_path`) and `_ingest_ts`.
- `_rescued_data` keeps unexpected columns or values instead of losing them.

---

## Step 04 · Silver quality gate

**Goal:** typed, checked, deduplicated data, with no row silently lost.

**What was built** (`notebooks/03_silver_clean`)

| Table | Bronze | Silver | Quarantined | Duplicates removed |
|---|---|---|---|---|
| `members_clean` | 122 | 118 | 1 | 3 |
| `bookings_clean` | 409 | 401 | 3 | 5 |
| `miles_transactions_clean` | 440 | 440 | 0 | 0 |
| `web_events_clean` | 700 | 700 | 0 | 0 |

`loyalty.silver.quarantine` holds 4 rows: a member without an ID, a negative fare, a booking without a member, and a flight before its booking.

**The flow, for every table**
1. **Clean and type:** trim, empty text → NULL, text → timestamp / date / `DECIMAL(10,2)` / integer.
2. **Check named rules**, such as *flight before booking* or *fare missing or negative*.
3. **Split:** passing rows → silver. Failing rows → quarantine with every failed rule, the record as JSON, the source file and the load time.
4. **Deduplicate:** `row_number()` over the business key, newest `_ingest_ts` first, keep row 1.
5. **Reconcile:** assert bronze = silver + quarantined + duplicates. The notebook stops if not.

**Decisions**
| Decision | Why |
|---|---|
| Quarantine, never fix silently | A negative fare might be a refund, a bug or a typo. Hiding it makes revenue wrong and nobody fixes the source. |
| `try_cast` / `try_to_timestamp` | A bad value becomes NULL and is quarantined, instead of crashing the whole job. |
| `DECIMAL(10,2)` for money | Floats round wrongly. |
| A rule that can't be checked (NULL) counts as failed | Unknown is not the same as valid. |
| Members keyed on `member_id` + `updated_at` | Identical resends are removed, but real changes survive for SCD2. |
| Silver rebuilt from bronze each run | Simple and idempotent at this size. At scale: incremental MERGE or Change Data Feed. |

---

## Interview questions these steps answer

| Question | Short answer |
|---|---|
| Why separate schemas per layer? | Access per layer, clear quality signal, isolation between layers. |
| Volume vs table? | Files vs rows. Raw files land in a volume, then Auto Loader turns them into bronze tables. |
| How do you avoid loading a file twice? | Auto Loader's checkpoint. Proven: the second run loaded 0 rows. |
| What is `_rescued_data`? | Auto Loader's safety net for unexpected columns or values. |
| How do you handle bad data? | Named rules, quarantine with reasons, reconciliation. Never silent fixes. |
| How do you deduplicate? | `row_number()` over the business key, newest load first. |
| Why seed test data, and how? | Reproducible runs. Use a dedicated `random.Random(seed)`, because the global seed is shared state. |
| Why is CSV text in bronze? | Bronze is raw. Types are applied in silver, where bad values can be caught. |
| Sources send history? | No, they send current state. SCD2 builds the history. |
