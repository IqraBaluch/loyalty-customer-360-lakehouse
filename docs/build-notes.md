# Build notes: Steps 01–08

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

## Step 05 · SCD2 history + identity map

**Goal:** never lose a member's past, and know which records are the same real person.

**What was built** (`notebooks/04_silver_scd2_identity`)

| Table | Rows | What it holds |
|---|---|---|
| `loyalty.silver.dim_member` | 120 | every version of every member, with `valid_from`, `valid_to`, `is_current`, `row_hash` |
| `loyalty.silver.identity_map` | 109 | `member_id` → `golden_customer_id` (106 real people) |
| `loyalty.silver.web_events_identified` | 700 | web events with their `golden_customer_id` (700 of 700 matched) |

**How SCD2 was built, two ways**
1. **Full build with window functions:** a `row_hash` (SHA-256 of first name, last name, email, phone, country, tier) fingerprints each version. `lag` removes "fake changes" (same hash as the version before). `lead` sets `valid_to` to the next version's `updated_at`. Result: 118 rows, 108 current, 10 closed.
2. **Incremental MERGE (staged union):** the change feed is unioned with itself. One copy is keyed on `member_id` and closes the current row when the hash differs. The other copy is keyed on NULL, so it never matches and inserts the new version. A test feed with 3 cases gave exactly the expected result: M000001 BASE → SILVER (old row closed, new row current), M000002 unchanged (skipped), M000200 new (inserted). Result: 120 rows, 109 current.

**Proof**
- Every member has exactly one current version (an `assert` checks it).
- Point in time: M000086 was **GOLD** on 1 Dec and **PLATINUM** on 3 Dec.

**Identity map**
- Rule: the same cleaned email (trimmed, lowercase) means the same person. The oldest `member_id` becomes the `golden_customer_id`.
- It merged all 3 planted re-registrations: Piot Khan → M000050 (Piotr), Len Kowalska → M000031 (Lena), Piot Rossi → M000085 (Piotr).
- Web events are joined through a **distinct** email → customer map. Without `distinct()`, an email shared by two member IDs would double its events (a join fan-out). Row count before and after the join is asserted equal.

**Decisions**
| Decision | Why |
|---|---|
| Hash of tracked columns | One comparison instead of six. An identical resend has the same hash, so no fake version is created. |
| `valid_to` NULL for the current row | Simple "current" filter, and point-in-time queries use `valid_from <= t < valid_to`. |
| Staged-union MERGE | Close the old version and insert the new one in **one** atomic statement. |
| Deterministic email match first | Exact, explainable and auditable. Fuzzy name matching (Piot vs Piotr) can be added later as a second rule with a confidence score. |
| Oldest ID wins | A stable choice: the golden ID doesn't change when more duplicates arrive. |

---

## Step 06 · Gold

**Goal:** one row per real person, plus KPIs and offer inputs the business can use directly.

**What was built** (`notebooks/05_gold`)

| Table | Rows | One row is |
|---|---|---|
| `loyalty.gold.customer_360` | 106 | one real person |
| `loyalty.gold.kpi_tier_summary` | 4 | one tier |
| `loyalty.gold.kpi_monthly_revenue` | 2 | one booking month |
| `loyalty.gold.customer_features` | 106 | one customer, with an offer hint |

**How it works**
- Every booking and miles row is joined to `identity_map`, so a re-registered ID's activity rolls up to the golden customer. Example: M000050 (Piotr) has 2 linked IDs, 7 confirmed bookings, €4,419.68 spend, 10,097 miles, favourite destination KRK, most searched KHI.
- Profile = the **current** SCD2 version of the golden member.
- `most_frequent()` finds favourite and most-searched destinations, with ties broken alphabetically so results are stable.
- **Left joins** keep customers with no bookings or web activity, and `coalesce` turns their missing counts into 0. An inner join would have dropped 7 customers.
- "Today" is fixed (`AS_OF = 2026-12-03`), so 30-day windows are reproducible.

**Checks**
- 0 bookings, miles rows or web events without a customer (asserted).
- 106 rows = 106 real people, 0 duplicates (asserted).
- Monthly revenue shows the late booking in its real month: November has 1 booking (€372.91), December 356 (€238,254.65).
- Total miles balance across tiers = 974,530, the same as the per-customer sum.

**Offer hints** (rules checked in order, the first match wins)
| Rule | Customers |
|---|---|
| Negative miles balance → review | 2 |
| No confirmed flight → welcome offer | 7 |
| Most searched destination ≠ favourite → route offer | 84 |
| Otherwise → thank-you offer | 13 |

**Finding:** 2 customers redeemed more miles than they earned. In production that points to missing history or a source bug, so gold flags it rather than hiding it.

---

## Step 07 · Governance

**Goal:** protect personal data and control access inside the platform, so every tool gets the same rules.

**What was built** (`notebooks/06_governance`)
- **Comments** on tables and key columns, and **tags** (`contains_pii`, `pii = email / phone`).
- **SQL functions** holding the rules: `mask_email`, `mask_phone`, `eu_markets_only`. Each uses `is_account_group_member()`.
- A **published table**, `loyalty.gold.customer_contacts`, with:
  - column masks on `email` and `phone`
  - a row filter on `country`
- **Grants:** `account users` get `USE CATALOG`, `USE SCHEMA` and `SELECT` on the published table only.

**Proof**
- As a reader outside both groups: 76 of 106 customers visible (US and PK hidden), emails shown as `l***@example.com`, phones as `+48 *** *** 881`.
- `SHOW GRANTS` lists `SELECT` on the table and `USE SCHEMA` on `loyalty.gold` for `account users`.
- Lineage in Catalog Explorer traces `customer_contacts` back through gold, silver and bronze.

**Decisions**
| Decision | Why |
|---|---|
| Masks on a published table, not on silver | The identity map joins on real emails. Masking silver would break the pipeline. Pipelines write raw; people read governed. |
| Rules as functions | Written once, reused, versioned, and enforced for SQL, Python and BI alike. |
| Group-based rules | Access changes by adding someone to a group, not by editing code. |
| Table dropped and rebuilt | Re-running is safe; masks and the filter are re-attached every time. |
| Grant the minimum | Analysts get only the published table, never bronze or silver. |

---

## Step 08 · Legacy migration and reconciliation

**Goal:** prove the lakehouse reproduces the legacy warehouse, and explain every difference before users switch.

**What was built** (`notebooks/07_migration`)
- `loyalty.legacy.td_bookings`: a simulated Teradata **SET table** (exact duplicates silently dropped: 409 → 404 rows), with **no quality rules**.
- `loyalty.legacy.td_monthly_revenue`: the legacy report, with the original Teradata SQL kept as a comment and translated to Databricks SQL (`SEL` → `SELECT`, `CAST(... AS FORMAT 'YYYY-MM')` → `date_format`, `ZEROIFNULL` → `coalesce`).
- `reconcile(name, legacy, new, columns)`: a reusable row-by-row comparison with `exceptAll` in both directions.

**Results**
| Check | Result |
|---|---|
| Row level | legacy 404, lakehouse 401: **401 identical**, 3 only in legacy, 0 only in lakehouse |
| Explanation | B0000402 *fare missing or negative*, B0000403 *member_id missing or invalid*, B0000404 *flight before booking*: all 3 matched to quarantine reasons |
| Report level | Nov identical (1 booking, €372.91); Dec 359 vs 356 bookings, €240,173.80 vs €238,254.65 |
| Gap check | €1,919.15 gap = −50.00 + 857.31 + 1,111.84, asserted to the cent |
| Verdict | **PASS**: every difference is explained by the new quality rules |

**Decisions**
| Decision | Why |
|---|---|
| Reconcile at row **and** report level | Matching totals can hide offsetting errors; row level finds them, report level proves what users will see. |
| `exceptAll` both ways | Catches missing rows, extra rows and changed values in one pass (like comparing a hash of each row). |
| Explain, don't just compare | A migration isn't done when numbers differ; it's done when every difference has a reason. |
| Fail loudly | `assert` stops the notebook if any difference is unexplained. |
| Watch Teradata semantics | SET tables drop duplicates silently. The new pipeline dedups explicitly, so behaviour is visible and tested. |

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
| What is SCD Type 2? | Keep every version of a record with a validity window, so history can be queried at any point in time. |
| How do you detect a real change? | Compare a hash of the tracked columns. Same hash = no new version. |
| How does SCD2 MERGE work? | Staged union: one copy closes the current row, a NULL-keyed copy inserts the new version. |
| How do you resolve identities? | Deterministic rules first (same cleaned email), oldest ID as the golden ID; fuzzy rules later with confidence scores. |
| What is a join fan-out? | Duplicate keys on one side multiply rows. Deduplicate the lookup side and assert the row count. |
| Why left joins in a customer 360? | Customers without activity must stay; coalesce turns missing counts into 0. |
| How do you guarantee one row per customer? | Aggregate everything by `golden_customer_id` first, then assert row count = distinct customers. |
| Why fix "today" in a pipeline? | Time windows become reproducible and testable. |
| What did the data reveal? | Negative miles balances: flagged for review, not hidden. |
| Column mask vs row filter? | A mask changes what a value looks like; a filter decides which rows you see. |
| Why not mask in the pipeline tables? | Joins need real values. Protect the published layer people read. |
| What does a user need to read a table? | `USE CATALOG` + `USE SCHEMA` + `SELECT`. |
| How do you find PII across the platform? | Tags on tables and columns, searchable in Catalog Explorer. |
| How do you validate a migration? | Row-level comparison (counts + `exceptAll` both ways) and report-level comparison, then explain every difference. Assert, don't eyeball. |
| What's a Teradata SET table gotcha? | It silently drops exact duplicate rows. The lakehouse must dedup explicitly or counts drift. |
| The numbers differ. Is the new system wrong? | Not necessarily. Here the gap was 3 invalid bookings the legacy report counted; the lakehouse quarantines them. |
