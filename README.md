<p align="center">
  <img src="assets/banner.svg" alt="Loyalty Customer 360 Lakehouse" width="100%">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white&labelColor=1e2a5a" alt="Databricks">
  <img src="https://img.shields.io/badge/Storage-Delta%20Lake-00ADD4?labelColor=1e2a5a" alt="Delta Lake">
  <img src="https://img.shields.io/badge/Engine-PySpark-e0913a?logo=apachespark&logoColor=white&labelColor=1e2a5a" alt="PySpark">
  <img src="https://img.shields.io/badge/Governance-Unity%20Catalog-a78bfa?labelColor=1e2a5a" alt="Unity Catalog">
  <img src="https://img.shields.io/badge/Architecture-Medallion-f2c94c?labelColor=1e2a5a" alt="Medallion">
  <img src="https://img.shields.io/badge/Step-08%20of%2010-2ea44f?labelColor=1e2a5a" alt="Progress">
  <img src="https://img.shields.io/badge/Status-building-5eead4?labelColor=1e2a5a" alt="Status">
</p>

<p align="center">
  An airline loyalty lakehouse on Databricks that turns <b>many messy records about the same traveller</b><br>
  into <b>one trusted, governed customer profile</b>, ready for personalized offers.
</p>

## The problem

An airline loyalty team wants to personalize offers, but its customer data is scattered and unreliable:

- Bookings, miles transactions and web events live in **separate systems**, so nobody sees the whole customer.
- The same traveller appears under **different IDs and spellings**, so one person looks like three.
- Feeds arrive with **duplicates, late records and broken rows**, and bad data quietly reaches reports.
- When a member's tier changes, the old value is **overwritten**, so past offers can't be explained.
- Emails and other **personal data are visible to everyone** who can query the tables.
- Part of the history still sits in a **legacy warehouse** that has to be migrated without losing a row.

## The solution

| | |
|---|---|
| 🥉🥈🥇 **Medallion layers** | Raw files land in bronze, get cleaned and modeled in silver, and become customer-ready tables in gold. |
| 🧭 **One customer ID** | An identity map links bookings, miles and web events to a single golden customer ID. |
| 🕰️ **Full history** | SCD Type 2 keeps every version of a member's tier and profile, so any date can be queried. |
| 🚧 **Quality gate** | Every record either reaches silver or lands in quarantine with a reason. Nothing is silently dropped. |
| 🔐 **Governed by Unity Catalog** | Access by group, masked personal data, row filters by market, and lineage for every table. |
| 🔁 **Proven migration** | Legacy tables are rebuilt in Databricks and reconciled with counts, sums and hashes. |
| ⚙️ **Deployed from Git** | One Lakeflow Job runs the pipeline; Asset Bundles and CI deploy it from this repo. |

<p align="center">
  <img src="assets/architecture.svg" alt="Architecture: Sources → Bronze → Silver → Gold → Consumers, with a quarantine for bad rows and Unity Catalog governance" width="100%">
</p>

<p align="center">
  <img src="assets/workflow.svg" alt="Lakeflow Job: generate_data → bronze_ingest → silver_clean → silver_members and silver_identity → gold_customer_360 → gold_loyalty_kpis and gold_features" width="100%">
</p>

<p align="center">
  <img src="assets/flowchart.svg" alt="Quality gate: each bronze record is validated, deduplicated and checked; failures go to quarantine; changed members get a new SCD2 version" width="100%">
</p>

> The diagrams show the target design. The build log below shows what is actually finished.

## Success criteria

| Goal | Target | Status |
|---|---|---|
| One profile per traveller | 0 duplicate customers in gold, proven by tests | ✅ 106 rows = 106 people |
| No silent data loss | bronze rows = silver + quarantine + removed duplicates | ✅ proven for all 4 tables |
| Full tier history | any member's tier on any past date, from SCD2 | ✅ point-in-time query works |
| Personal data protected | email masked for non-privileged groups | ✅ masked email and phone, EU-only rows |
| Migration you can trust | legacy vs lakehouse: counts, sums and hashes match | ✅ every difference explained: PASS |
| Repeatable deployment | whole pipeline deployed from Git with one command | ⏳ |

<p align="center">
  <img src="assets/progress.svg" alt="Build progress" width="100%">
</p>

## Build log

What each step built, why, and the interview questions it answers: [`docs/build-notes.md`](docs/build-notes.md).

| Step | What gets built | Status |
|---|---|---|
| 01 | Setup: repo, Databricks workspace, Git folder, catalog, schemas, volumes | ✅ Done |
| 02 | Synthetic loyalty data with deliberate duplicates, late and broken rows | ✅ Done |
| 03 | Bronze: incremental ingestion with Auto Loader | ✅ Done |
| 04 | Silver: types, deduplication, quality checks and quarantine | ✅ Done |
| 05 | Silver: SCD2 member history with MERGE, plus the identity map | ✅ Done |
| 06 | Gold: customer_360, loyalty KPIs, personalization features | ✅ Done |
| 07 | Governance: grants, email masking, row filters | ✅ Done |
| 08 | Legacy warehouse migration and reconciliation | ✅ Done |
| 09 | Lakeflow Job, Asset Bundle, tests with pytest, CI | ⏳ Next |
| 10 | Results, demo video, write-up | 🔜 Planned |

## What exists so far

Unity Catalog layout, created by [`notebooks/00_setup`](notebooks/00_setup.ipynb):

```
loyalty                      # catalog: one per project
├── bronze                   # raw, append-only tables
│   └── landing (volume)     # raw source files land here: /Volumes/loyalty/bronze/landing/
├── silver                   # cleaned, deduplicated, historized
├── gold                     # business-ready tables
└── ops                      # operational data
    └── checkpoints (volume) # streaming checkpoints
```

Landing files, written by [`notebooks/01_generate_data`](notebooks/01_generate_data.ipynb) (seeded, so every run produces the same data):

| Folder | Format | Batch 1 (1 Dec) | Batch 2 (2 Dec) |
|---|---|---|---|
| `members/` | CSV | 100 rows | 22 rows |
| `bookings/` | CSV | 300 rows | 109 rows |
| `miles_transactions/` | CSV | 328 rows | 112 rows |
| `web_events/` | JSON Lines | 500 rows | 200 rows |

Problems planted in batch 2, on purpose, for the pipeline to handle:

| # | Problem | Handled by |
|---|---|---|
| 1 | 10 members move up a tier | SCD2 history |
| 2 | 3 members re-sent with identical data | SCD2 skips unchanged rows |
| 3 | 3 people re-register with a new ID, the same email in capitals and a shortened first name | identity map |
| 4 | a member with no `member_id` | quarantine |
| 5 | 5 bookings re-sent exactly | deduplication |
| 6 | a booking from 15 Nov arriving late | incremental load |
| 7 | a negative fare, a booking with no member, a flight before its booking | quarantine |

Web events carry only an email, in messy spellings (capitals, spaces), and no `member_id`.

Bronze tables, loaded by [`notebooks/02_bronze_ingest`](notebooks/02_bronze_ingest.ipynb) with Auto Loader:

| Table | Rows | Source |
|---|---|---|
| `loyalty.bronze.members_raw` | 122 | CSV |
| `loyalty.bronze.bookings_raw` | 409 | CSV |
| `loyalty.bronze.miles_transactions_raw` | 440 | CSV |
| `loyalty.bronze.web_events_raw` | 700 | JSON Lines |

- Incremental: re-running the notebook loads **0 new rows**. The checkpoint in `/Volumes/loyalty/ops/checkpoints/` remembers every file.
- Raw: every data column is kept as text. Each row also records `_source_file` and `_ingest_ts`.
- Safe: values that don't fit the schema go to `_rescued_data` instead of being lost.

Silver tables, built by [`notebooks/03_silver_clean`](notebooks/03_silver_clean.ipynb) (the quality gate):

| Table | Bronze | Silver | Quarantined | Duplicates removed |
|---|---|---|---|---|
| `members_clean` | 122 | 118 | 1 | 3 |
| `bookings_clean` | 409 | 401 | 3 | 5 |
| `miles_transactions_clean` | 440 | 440 | 0 | 0 |
| `web_events_clean` | 700 | 700 | 0 | 0 |

- **Typed:** timestamps, dates, `DECIMAL(10,2)` for money (never float), integers for miles. Bad values become NULL with `try_cast` instead of crashing the job.
- **Checked:** every table has named business rules (e.g. *flight before booking*, *fare missing or negative*).
- **Quarantined, not dropped:** failing rows land in `loyalty.silver.quarantine` with every failed rule, the full record as JSON, the source file and load time.
- **Deduplicated:** one row per business key, newest load wins. Members are keyed on `member_id` + `updated_at`, so real changes survive for SCD2 while identical resends are removed.
- **Reconciled:** the notebook asserts bronze = silver + quarantined + duplicates for every table, and stops if a row is lost.

Member history and identity, built by [`notebooks/04_silver_scd2_identity`](notebooks/04_silver_scd2_identity.ipynb):

| Table | Rows | What it holds |
|---|---|---|
| `dim_member` | 120 | SCD Type 2: every version of every member with `valid_from`, `valid_to`, `is_current` and a `row_hash` fingerprint |
| `identity_map` | 109 | each `member_id` → one `golden_customer_id` (106 real people; 3 re-registrations merged) |
| `web_events_identified` | 700 | web events with their `golden_customer_id` (700 of 700 matched) |

- **Full build:** `lag` drops fake changes (same hash), `lead` sets each version's `valid_to`. 10 members have 2 versions after their tier upgrades.
- **Incremental update:** a `MERGE` with the staged-union pattern closes the old version and inserts the new one in one statement. Unchanged records are skipped by comparing hashes, and new members are inserted.
- **Point in time:** M000086 was GOLD on 1 Dec and PLATINUM on 3 Dec.
- **Checks:** every member has exactly one current version; linking web events didn't change the row count (no join fan-out).

Gold tables, built by [`notebooks/05_gold`](notebooks/05_gold.ipynb):

| Table | Rows | One row is |
|---|---|---|
| `customer_360` | 106 | one real person: profile, linked IDs, bookings, spend, next flight, favourite destination, miles balance, web activity |
| `kpi_tier_summary` | 4 | one tier: customers, total and average spend, miles balance |
| `kpi_monthly_revenue` | 2 | one booking month: bookings, revenue, active customers |
| `customer_features` | 106 | one customer: spend band, recency, destinations and a rule-based offer hint |

- **One row per real person:** bookings and miles of re-registered IDs roll up to their golden customer. Asserted: 106 rows, 106 people, 0 duplicates.
- **Nothing lost:** every booking, miles row and web event links to a customer (asserted). Customers without activity stay, with zeros.
- **Reproducible:** "today" is fixed at 2026-12-03, so 30-day windows never drift.
- **Offer hints:** 84 route offers (searched a destination they don't usually fly to), 13 thank-you, 7 welcome (no flight yet), 2 flagged for review.
- **Finding:** 2 customers have a negative miles balance (redeemed more than earned). Gold flags them instead of hiding them.

| Tier | Customers | Total spend (EUR) | Avg spend (EUR) |
|---|---|---|---|
| BASE | 29 | 52,358.88 | 1,805.48 |
| SILVER | 18 | 40,986.26 | 2,277.01 |
| GOLD | 23 | 68,667.95 | 2,985.56 |
| PLATINUM | 36 | 76,614.47 | 2,128.18 |

Governance, applied by [`notebooks/06_governance`](notebooks/06_governance.ipynb) with Unity Catalog:

| Control | Where | Effect |
|---|---|---|
| Column masks | `gold.customer_contacts.email`, `.phone` | `p***@example.com`, `+48 *** *** 171` unless the reader is in `pii_readers` |
| Row filter | `gold.customer_contacts` | EU markets only (PL, DE, AT, CH, BE) unless the reader is in `loyalty_global_team`: 76 of 106 rows visible |
| Grants | catalog, schema, table | `account users` get `USE CATALOG`, `USE SCHEMA` and `SELECT` on the published table only |
| Comments and tags | gold tables and PII columns | `contains_pii`, `pii = email / phone`: searchable in Catalog Explorer |
| Lineage | automatic | every gold table traces back through silver and bronze to the landing files |

Pipeline tables stay unmasked because the identity map needs real emails. People read the governed, published table.

Legacy migration, proven by [`notebooks/07_migration`](notebooks/07_migration.ipynb):

A simulated Teradata-style warehouse (`loyalty.legacy`: a SET table that silently drops duplicates, and no quality rules) was reconciled against the lakehouse.

| Level | Legacy | Lakehouse | Result |
|---|---|---|---|
| Bookings (row by row) | 404 rows | 401 rows | 401 identical; 3 only in legacy, 0 only in lakehouse |
| Revenue, Nov 2026 | 1 booking, €372.91 | 1 booking, €372.91 | identical |
| Revenue, Dec 2026 | 359 bookings, €240,173.80 | 356 bookings, €238,254.65 | gap €1,919.15 |

- The 3 legacy-only bookings are exactly the ones the new quality rules quarantine: a **negative fare** (−€50.00), a booking with **no member**, and a **flight before its booking**.
- The revenue gap (−50.00 + 857.31 + 1,111.84 = **€1,919.15**) equals their fares to the cent. The notebook asserts this.
- **Verdict: PASS.** The lakehouse reproduces the legacy report, and the migration exposed 3 bad rows the legacy report had been counting as revenue.

Repo structure:

```
loyalty-customer-360-lakehouse/
├── notebooks/
│   ├── 00_setup.ipynb           # catalog, schemas, volumes (idempotent: safe to re-run)
│   ├── 01_generate_data.ipynb   # seeded synthetic data, 2 batches, with planted problems
│   ├── 02_bronze_ingest.ipynb   # Auto Loader: landing files -> bronze Delta tables
│   ├── 03_silver_clean.ipynb    # quality gate: type, check, quarantine, dedup, reconcile
│   ├── 04_silver_scd2_identity.ipynb  # SCD2 member history (window + MERGE), identity map
│   ├── 05_gold.ipynb            # customer_360, KPIs, offer features
│   ├── 06_governance.ipynb      # masks, row filter, grants, tags, comments
│   └── 07_migration.ipynb       # legacy simulation, SQL translation, row + report reconciliation
├── docs/build-notes.md          # what each step built, the decisions, interview Q&A
├── assets/                      # README images
└── README.md
```

## About me

Data engineer working with Microsoft Fabric, Databricks and Snowflake (SnowPro Core certified). Profile: [github.com/IqraBaluch](https://github.com/IqraBaluch)
