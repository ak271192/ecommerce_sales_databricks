# E-commerce Sales Data Processing (Databricks + PySpark)

This repo implements the "Lead Data Engineer Task". It takes the raw files `Customer.xlsx`, `Products.csv` and `Orders.json`, turns them into **raw**, **enriched** and **aggregate** Delta tables, and produces the profit reports using **Spark SQL**. All transformation logic is PySpark in a tested Python package. The Databricks notebooks only call that package.

```
data/                       source files (from the shared Drive folder)
src/ecom_sales/
  config.py                 table names, PipelineConfig (source dir, schema, table format)
  readers.py                Task 1: read xlsx / csv / json -> raw DataFrames
  cleaning.py               data-quality rules: name cleansing, dates, money rounding, quarantine
  enrichment.py             Tasks 2-3: enriched customers, products, orders
  aggregation.py            Task 4: profit aggregate
  sql_queries.py            Task 5: the four SQL queries (shared by notebook and tests)
  pipeline.py               orchestration, one function per task
  writers.py, utils.py, exceptions.py
notebooks/                  Databricks notebooks 00_config ... 05_sql_aggregates
tests/                      pytest unit, end-to-end and integration tests (268 tests)
scripts/run_local.py        run everything locally and print the SQL outputs
databricks.yml              Asset Bundle: a 5-task job (one task per notebook)
```

## Tables

| Task | Table | Grain | Contents |
|---|---|---|---|
| 1 | `raw_customers` | source row | Customer.xlsx as delivered. All columns are strings and use snake_case. Includes `_source_file` and `_ingested_at` |
| 1 | `raw_products` | source row | Products.csv as delivered (all strings) |
| 1 | `raw_orders` | source row | Orders.json as delivered: explicit schema, every value kept as its exact source text (typed in the enriched layer) |
| 2 | `enriched_customers` | `customer_id` | Cleansed name (original kept in `customer_name_raw`), lower-cased email, and phone with spreadsheet-corrupted values set to NULL. Also has lifetime `total_orders`, `total_order_lines`, `total_quantity`, `total_sales`, `total_profit`, `first_order_date` and `last_order_date` |
| 2 | `enriched_products` | `product_id` | De-duplicated product master with `source_row_count`, typed `price_per_product`, and the same sales metrics |
| 3 | `enriched_orders` | order line | Order info, **`profit` as DECIMAL(18,2) rounded to 2 dp**, `customer_name`, `country`, `category`, `sub_category` and `order_year` |
| 3 | `quarantine_orders` | order line | Rows that failed DQ rules, with a `dq_errors` array that lists every broken rule |
| 4 | `agg_profit` | year × category × sub-category × customer | `total_profit`, `total_quantity`, `order_line_count` |
| 5 | (queries) | | Profit by Year · Year + Category · Customer · Customer + Year, all from `agg_profit` |

`agg_profit` stores only additive measures, so every Task 5 output is a plain `SUM` roll-up of it. The tests check that every output reconciles to the same grand total.

## Running it

### On Databricks
1. Upload the three files to a Unity Catalog volume, e.g. `/Volumes/main/ecommerce_sales/landing`.
2. Clone the repo as a Git folder. Run `notebooks/01` → `05` in order, setting the `source_dir` and `database` widgets. Alternatively, deploy the job with `databricks bundle deploy -t dev && databricks bundle run ecommerce_sales_pipeline -t dev`. The job has no cluster spec, so it uses serverless compute; add a `job_clusters` block to use a classic cluster.
3. Requires DBR 14.3 LTS+ (Spark 3.5). Notebook 01 installs `openpyxl` for the Excel file.

### Locally (clone and run on your machine)
Locally the pipeline runs on a single-machine Spark and writes Parquet tables instead of Delta. Everything else is the same code that runs on Databricks.

#### 1. Prerequisites
| Tool | Version | Check |
|---|---|---|
| Git | any | `git --version` |
| Python | 3.9 – 3.11 | `python3 --version` |
| Java (JDK) | 11 or 17 (PySpark 3.5 needs it to start Spark) | `java -version` |

Installing Java 17 if `java -version` reports it is missing:
* **macOS:** `brew install openjdk@17`. Without Homebrew, download the Temurin 17 `.pkg` for your chip (Apple Silicon = aarch64, Intel = x64) from https://adoptium.net and run it.
* **Ubuntu / Debian:** `sudo apt-get install -y openjdk-17-jdk`
* **Windows:** use [WSL2](https://learn.microsoft.com/windows/wsl/install) with Ubuntu and follow the Ubuntu steps. Running Spark directly on Windows also needs Hadoop `winutils.exe`, which is not covered here.

Then point `JAVA_HOME` at the JDK. Add these lines to `~/.zshrc` (macOS) or `~/.bashrc` (Linux) so new terminals pick them up:
```bash
# macOS (Homebrew)
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
# macOS (Temurin .pkg)
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
# Ubuntu / Debian
export JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64"   # use ...-arm64 on ARM machines

export PATH="$JAVA_HOME/bin:$PATH"
```
Open a new terminal and confirm that `java -version` prints version 17.

#### 2. Clone the repository
```bash
git clone https://github.com/ak271192/ecommerce_sales_databricks.git
cd ecommerce_sales_databricks
```

#### 3. Create a virtual environment and install the dependencies
```bash
python3 -m venv .venv
source .venv/bin/activate          # run this again in every new terminal
pip install --upgrade pip
pip install -r requirements.txt    # pyspark, pandas, openpyxl, pytest, pytest-cov
```

#### 4. Add the source files
The source files are not in the repository. Put `Customer.xlsx`, `Products.csv` and `Orders.json` (from the shared Drive folder) in `data/`. File names are case-sensitive. Without them, the unit and small end-to-end tests still run, the integration test is skipped, and `run_local.py` fails with `DataSourceError`.

#### 5. Run the tests
```bash
python -m pytest                          # all tests, with a coverage report
python -m pytest -m "not integration"     # skip the run against the real files in data/
python -m pytest tests/test_cleaning.py   # one file
python -m pytest -k enrich -v             # tests whose name contains "enrich"
python -m pytest -x --no-cov              # stop at the first failure, no coverage
```
The full suite takes about a minute. Open `htmlcov/index.html` to see coverage line by line.

#### 6. Run the pipeline
```bash
python scripts/run_local.py                          # uses data/, shows 20 rows per output
python scripts/run_local.py --source-dir /path/to/files --rows 50
python scripts/run_local.py --max-quarantine-ratio 0.2   # tolerate more bad lines
```
It rebuilds every table under `.local_warehouse/` (deleted at the start of each run; `--warehouse-dir` changes the location), prints row counts and data-quality stats, then prints the four SQL outputs. If more than 5% of order lines are quarantined it stops with `DataQualityError`; the lines are in the `quarantine_orders` table.

#### Troubleshooting
| Error | Cause and fix |
|---|---|
| `JAVA_GATEWAY_EXITED` / `Unable to locate a Java Runtime` | Java is not installed or `JAVA_HOME` is not set in this terminal. Repeat step 1 and check `java -version` |
| `UnsupportedClassVersionError` or other Java errors at start-up | Wrong Java version. Use JDK 11 or 17 |
| `ModuleNotFoundError: pyspark` (or `ecom_sales`) | The virtual environment is not active. Run `source .venv/bin/activate` from the repo root |
| `DataSourceError: ... not found` | The source files are missing from `data/`, or named differently (see step 4) |
| Spark cannot bind to an address / hostname warnings | Run `export SPARK_LOCAL_IP=127.0.0.1` and try again (common on VPNs) |

## Data-quality findings and how they are handled

I profiled the source data before writing the rules.

| Issue found | Volume | Handling |
|---|---|---|
| Customer names with injected digits, symbols and spaces (`Gary567 Hansen`, `Tam&^*ara Willing___)ham`, `Victo 3456ria Brennan`) | 68 of 793 | `clean_person_name` (see below). The original is kept in `customer_name_raw` |
| Customer name is NULL | 8 | Kept as NULL in `enriched_customers`. Shown as `Unknown` in `enriched_orders`. `customer_id` stays the key |
| Phone is a spreadsheet error code (`#ERROR!`): the value was evaluated as a formula on export and the number was lost | 103 of 793 | `clean_phone` sets it to NULL in `enriched_customers` (any `#…` error code is handled the same way). The customer is kept. The delivered value stays in `raw_customers` |
| Phone is a negative number (`-4998`): a value like `555-1234` was evaluated as a subtraction | 32 | Set to NULL, as are values with fewer than 7 digits |
| Phone has 9 digits (`563679462`): probably stored as a number, losing a leading zero | 7 | Kept as delivered. Restoring the zero would be a guess |
| Phone formats vary (`(674)013-3817x46967`, `016.495.1634x0752`, `7258076391`) | ~650 | Kept as delivered. These are valid numbers, and the task does not need a standard format |
| Duplicate `product_id` with different name / state / price (category and sub-category always agree) | 33 ids | One row per id, chosen deterministically (alphabetically first name, then state). `source_row_count` shows how many rows were collapsed |
| Orders whose `product_id` is not in Products.csv | 204 lines / 44 ids | Kept (left join), with category and sub-category set to `Unknown`, so their profit is still counted. The count is logged as a warning |
| Dates as `d/M/yyyy` without zero padding (`6/10/2016` = 6 Oct) | all | Parsed with `try_to_timestamp`, so a bad value becomes NULL and is quarantined instead of failing the job (this also holds with ANSI mode on) |
| Float noise in profit (`0.30000000000000004`) | 95 | `to_money`: cast to a wide DECIMAL, round HALF_UP to 2 dp, store as DECIMAL(18,2). Sums are exact |
| `order_id` year prefix disagrees with `order_date` | 7 | `order_year` comes from `order_date` |
| Same order_id + product_id on two lines | 8 | Kept: each line has its own `row_id`. Only rows that are exact duplicates *as delivered* are removed. Two lines with the same `row_id` that only become equal after cleansing (`ca-1 ` vs `CA-1`, 10.001 vs 10.004) are both quarantined, since the source disagrees with itself |
| Profit impossible for the line's sales amount: a whole number that has lost its decimal point (row 3111: profit 5,404 on sales of 203.52; row 4111: −16,438 on 224.94) | 7 | Quarantined: profit above `price` (4 lines) or a loss of more than 5× `price` (3 lines). The worst genuine loss in the data is 2.76× and no genuine line has profit above sales. Removing them changes total profit by **+7,240.98** (with the lines below) |
| Sales amount about 100× the list price, decimal point lost (row 6830: 94,278 for 4 units listed at 58.92) | 24 | Quarantined when the unit price exceeds 20× the product's highest list price. Genuine lines are at most 5×, the bad ones 80–400×. Products missing from the master are not checked |
| US postal code lost its leading zero in Excel (`2149` for `02149`; Massachusetts, New Jersey, Connecticut, Rhode Island) | 32 | Padded to 5 digits in `enriched_customers`. Only 3–4 digit values for the United States are changed |
| Address ZIP never matches the `Postal Code` column; addresses look synthetic | all | Not used by the pipeline; kept as delivered |

Validation rules on order lines (each failure is quarantined, never silently dropped):
* `row_id`, `order_id`, `customer_id`, `product_id` and `profit` must not be null.
* `row_id` must be unique. If two different lines share one, both are quarantined, because there is no basis for choosing between them.
* `order_date` must be a valid date between `EARLIEST_VALID_DATE` (2000-01-01, in `config.py`) and today, and `ship_date` must not be before it. A missing `ship_date` is allowed, but one that is present and unparseable or out of range is quarantined.
* `quantity` must be a whole number > 0, `price` must be ≥ 0, and `discount` must be in [0, 1].
* `ship_mode` must be one of Standard Class, Second Class, First Class or Same Day (`SHIP_MODES` in `config.py`).
* All lines of one `order_id` must have the same customer, order date and ship mode. Otherwise every line of that order is quarantined.
* Amounts must be plausible: `profit` ≤ `price`, `profit` ≥ −5 × `price`, and unit price ≤ 20 × the product's list price (`MAX_LOSS_TO_PRICE`, `MAX_PRICE_TO_LIST_PRICE` in `config.py`).
* A value that is present but cannot be converted (`"2.5"` as a quantity, `$10.00`, `NaN`, `Infinity`, or an amount too large for DECIMAL(18,2)) is quarantined with a message naming the column, rather than silently becoming NULL.

On the real data 31 of 9,994 lines (0.3%) are quarantined, all for implausible amounts. If more than 5% of lines fail (`max_quarantine_ratio` in `PipelineConfig`), the job writes the quarantine table and then stops with `DataQualityError` before writing `enriched_orders`, because a broken delivery would otherwise produce quietly wrong totals.

**Name cleansing.** It runs in 4 steps:
1. A run of non-letters that contains a digit or symbol is treated as noise inside a word when it sits after a letter and before a lower-case letter. The whole run, spaces included, is removed: `Tho   12 =-.mas` → `Thomas`.
2. If the run is followed by an upper-case letter, it marks the start of a new word, so the space stays: `Paul  4567Van Hugh` → `Paul Van Hugh`.
3. An apostrophe or hyphen is kept only when it sits between two letters (`O'Rourke`, `Corey-Lock`). A full stop is kept only after a single capital letter (initials: `J. R. Smith`).
4. All other non-letters are removed, accents are kept (`Bühler`), and whitespace is collapsed.

Known limitations: a digit that *replaced* a letter cannot be recovered (`Bi1l` → `Bil`, `Maribeth 5chnelling` → `Maribethchnelling`). Step 1 relies on capital letters, so an all-lower-case name with noise between two words is joined (`mary 12smith` → `marysmith`). That is why the raw value is retained.

## Assumptions
* In Orders.json, `Price` is the **line sales amount** (unit price × quantity, after discount). For example, 81.882 × 7 = 573.17. It is summed as `total_sales`.
* "Profit rounded to 2 decimal places" applies to each order line. Aggregates sum the rounded line values, which matches what a business user would get by adding up the visible values.
* "Profit by Customer" is grouped by `customer_id` and `customer_name`, because names are not unique and can be NULL.
* A missing dimension never drops a fact. The order is kept and labelled `Unknown`.
* Lines with implausible amounts are excluded from the profit figures (and kept in `quarantine_orders`) rather than corrected: the lost decimal point could be at more than one position, so any correction would be a guess.
* Every step does a full overwrite, so re-running gives the same result (this is tested). For incremental loads, switch raw ingestion to Auto Loader and the enriched tables to `MERGE` on their keys.

## Error handling
* `DataQualityError` is raised when more than `max_quarantine_ratio` (default 5%) of order lines fail validation.
* `DataSourceError` is raised for a missing, unreadable or empty source file, and for an orders file that is not valid JSON (e.g. truncated in transfer).
* `SchemaValidationError` is raised when a required column is missing, or when two source columns map to the same snake_case name. It is checked on every source and at the input of every transformation, and the message lists the columns that are missing and the ones that were found.
* Bad values (unparseable numbers or dates, NaN, amounts too large for DECIMAL) are converted with `try_cast` / `try_to_timestamp` and a range guard, so they never raise, even with ANSI mode on. They are then quarantined, so one bad record never fails the whole load.
* Each step logs row counts. Each step also logs warnings for quarantined rows and for orders with unknown products.

## Performance and scalability
* Explicit schema for JSON, so Spark skips the inference pass.
* Dimensions are one row per key and broadcast-joined to orders. This avoids a shuffle of the large table and cannot fan out rows (this is tested).
* Order lines are checked once per step. The check (dedupe, two window functions, a join) is persisted while a step writes its tables and counts them, then released, also when the step fails. Without this Spark would recompute it for every write and count (this is tested).
* Money is DECIMAL, which gives exact sums with no floating-point drift across partitions.
* Each notebook reads the previous step's table, so tasks can be retried independently in the job.
* At this volume (10k orders) partitioning would only add small files. At scale, partition or liquid-cluster `enriched_orders` by `order_year`.
* The Excel file is read with pandas on the driver. That is fine at 800 rows. For large workbooks, use `com.crealytics:spark-excel`, or ask for CSV/Parquet at the source.

## Tests (TDD)
| File | Covers |
|---|---|
| `test_utils.py` | column standardisation (incl. BOM and clashing names), schema validation, trimming |
| `test_readers.py` | quoted CSV, BOM header, multi-line JSON kept as exact strings, badly typed JSON values, truncated/malformed JSON, xlsx NaN → NULL, first sheet only, missing/empty/corrupt files, missing columns, `dbfs:/` paths |
| `test_cleaning.py` | 30+ real dirty names and initials, corrupted and valid phone values, HALF_UP rounding (`2.675` → `2.68`, `-1.005` → `-1.01`), NaN/Infinity/overflow amounts, date parsing incl. invalid, leap-year, out-of-range and future dates, each DQ rule and boundary value, unconvertible values (with ANSI mode on and off), implausible profit and price (real examples and exact limits), list-price check with duplicate/unknown/unpriced products, ship modes, inconsistent orders, de-duplication, conflicting `row_id`s |
| `test_enrichment.py` | customer and product de-duplication, phone clean-up keeps the customer, US postal codes padded, metrics, customers without orders, unknown product/customer (and both), IDs differing in case/spaces, non-numeric product prices, no valid orders, no fan-out, profit total preserved |
| `test_aggregation_and_sql.py` | aggregate grain and sums, each of the 4 SQL outputs, same-name customers kept apart, reconciliation to grand total, empty input, `catalog.schema` table names |
| `test_pipeline.py` | end-to-end on small files, idempotency, `run_local.py` run twice in fresh processes, quarantine limit (default, exceeded, clean delivery), list-price check wired in, warnings logged, every order failing validation, truncated orders file, config paths, Delta writer options, and an **integration test on the real data** that reconciles Spark's profit by year against an independent pure-Python calculation |

Run with `python -m pytest`. Coverage (lines and branches) is reported in the terminal and in `htmlcov/index.html`; add `--no-cov` to skip it.

## Expected results on the real data
These numbers come from an independent pure-Python calculation using the same rules, including the exclusion of the 31 implausible lines. The integration test asserts that the Spark output matches them.

| Year | Profit |
|---|---|
| 2014 | 49,602.64 |
| 2015 | 61,617.98 |
| 2016 | 81,330.58 |
| 2017 | 93,106.81 |
| **Total** | **285,658.01** |

9,963 of 9,994 order lines are kept, 204 of them with category `Unknown`; 31 are quarantined. There are 793 enriched customers and 1,818 enriched products. Summing every line in the file, including the implausible ones, would give 278,417.03.
