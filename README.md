# Library ETL Pipeline

## Overview

This project builds a unified, clean book catalogue by combining three heterogeneous datasets into a single enriched table. The pipeline is orchestrated by Apache Airflow 3 using the TaskFlow API, runs entirely on local disk, and is containerised with Docker Compose.

The end goal is a single CSV — `data/silver/library_cleaned.csv` — where every row is a book with a consistent schema: ISBN, title, authors, description, publication year, cover image URL, average rating, rating count, and category.

---

## The three source datasets

### Dataset 1 — The library database (`library.db`)

A SQLite database that acts as the master reference for the project. It contains three tables:

- `books` — the main catalogue with ~1.1 million entries. Authors and categories are stored as lists of integer IDs (e.g. `[12, 47]`), not plain text.
- `authors` — maps author IDs to author names.
- `categories` — maps category IDs to category names.

This dataset is the most complete in terms of metadata but its author/category encoding makes it unusable directly. It also has no cover image URLs.

### Dataset 2 — Scraped books (`books_to_scrape.json`)

1 000 books scraped live from [books.toscrape.com](https://books.toscrape.com). Each record contains the book's title, price, star rating (as a word: One–Five), stock availability, cover image URL, description, and category — all in plain text. This is the only source of cover image URLs in the entire project.

The critical limitation is that this dataset has no ISBN, no author name, and no publication date. These must be recovered by joining against Dataset 1 on the book title.

### Dataset 3 — Books CSV + ratings CSV

Two CSV files from a community book-rating platform:

- `books.csv` — ISBN, title, author, and publication year for several hundred thousand books.
- `ratings.csv` — individual user ratings (scale 0–10) stored as one row per user-book pair, semicolon-delimited.

Ratings must be aggregated per ISBN before they can be used. The dataset lacks descriptions and categories, which are filled in from Dataset 1 on ISBN.

---

## Why three datasets?

No single dataset is complete on its own:

| Field | DS1 (library.db) | DS2 (scraped) | DS3 (CSV + ratings) |
|---|---|---|---|
| ISBN | Yes | No | Yes |
| Title | Yes | Yes | Yes |
| Authors | Yes (ID lists) | No | Yes (plain text) |
| Description | Yes | Yes (scraped) | No |
| Publication date | Yes | No | Yes |
| Cover image URL | No | Yes | No |
| Rating avg / count | Yes | No | Computed from ratings.csv |
| Category | Yes (ID lists) | Yes (plain text) | No |

The pipeline resolves these gaps by using Dataset 1 as a lookup table to fill in what the other two datasets are missing.

---

## Pipeline architecture

The pipeline follows a classic ETL structure with one additional scraping step. All intermediate files are written to `data/bronze/transformed/` and the final output lands in `data/silver/`.

```
data/bronze/
  library.db                      <- DS1: read directly, never modified
  books.csv                       <- DS3: read directly, never modified
  ratings.csv                     <- DS3: read directly, never modified
  books_to_scrape.json            <- DS2: produced by the scrape task
  transformed/
    ds1_lookup.csv                <- DS1 after ID decoding
    ds2_clean.csv                 <- DS2 after cleaning and DS1 enrichment
    ds3_clean.csv                 <- DS3 after rating aggregation and DS1 enrichment
data/silver/
  library_cleaned.csv             <- final unified output
```

### Task graph

```
extract_ds1 --> transform_ds1 --+--> transform_ds2 --+
scrape_ds2  --------------------+                    +--> combine_and_load
extract_ds3 --> transform_ds3 -----------------------+
```

`extract_ds1`, `scrape_ds2`, and `extract_ds3` all run in parallel at the start. `transform_ds1` must complete before either downstream transform can run because both need the decoded DS1 lookup table.

---

## Task-by-task description

### `extract_ds1`
Opens `library.db` and reads the `books`, `authors`, and `categories` tables into memory. No transformation — this task exists to make the extraction an explicit, observable step in the DAG.

### `scrape_ds2`
Iterates through all 50 pages of books.toscrape.com, fetching each book's detail page individually. Uses a browser User-Agent header and polite delays (0.3 s between articles, 1.0 s between pages) to avoid getting blocked. Retries failed requests with exponential backoff (3 s, 9 s, 27 s…). Saves the raw result as `books_to_scrape.json` in the bronze folder.

### `extract_ds3`
Reads `books.csv` (comma-separated) and `ratings.csv` (semicolon-separated) from disk, renames columns to a consistent schema (`isbn10`, `title`, `authors`, `publication_date`, `rating`), and returns both DataFrames.

### `transform_ds1`
Calls `extract_ds1` internally, then:
- Decodes the `authors` column from `[1, 2]` ID lists to `"Author One, Author Two"` plain text using the authors table as a dictionary.
- Does the same for `categories`.
- Normalises `publication_date` to a 4-digit year string, coercing any dirty values (like `"DK Publishing Inc"`) to null.
- Deduplicates on title, keeping the first occurrence.

Writes the result as `ds1_lookup.csv` — the shared reference table used by both downstream transforms.

### `transform_ds2`
Reads `books_to_scrape.json` and `ds1_lookup.csv`, then:
- Strips the `Â£` encoding artefact from the price column and casts to float.
- Maps star rating words (`One`–`Five`) to integers (1–5).
- Normalises `in_stock` to a boolean.
- Deduplicates on title.
- Left-joins `ds1_lookup` on title to recover `isbn10`, `authors`, `description`, `publication_date`, `rating_avg`, and `rating_count`. Books with no title match in DS1 keep null for those fields.
- Resolves the `category` column: uses the scraped category when present, falls back to the DS1 decoded category otherwise.

Writes the result as `ds2_clean.csv`.

### `transform_ds3`
Calls `extract_ds3` internally, then:
- Groups `ratings.csv` by `isbn10` and computes `rating_avg` (mean) and `rating_count` (count) per book.
- Inner-joins the aggregated ratings onto `books.csv` on `isbn10` — books with no ratings are dropped.
- Left-joins `ds1_lookup` on `isbn10` to recover `description` and `categories`.
- Normalises `publication_date` the same way as DS1 (coerce to numeric year, replace zeros with null).
- Sets `img_url` to null since this dataset has no image data.

Writes the result as `ds3_clean.csv`.

### `combine_and_load`
Reads `ds2_clean.csv` and `ds3_clean.csv`, aligns both to the same 9-column target schema, concatenates them with DS2 first, then deduplicates on `isbn10` keeping the first occurrence (DS2). This means when a book appears in both datasets, the scraped version takes priority because it carries the cover image URL.

Writes the final output to `data/silver/library_cleaned.csv`.

---

## Final schema

| Column | Type | Source |
|---|---|---|
| `isbn10` | string | DS1 via title join (DS2), DS3 directly |
| `title` | string | all three datasets |
| `authors` | string | DS1 (decoded from IDs), DS3 (plain text) |
| `description` | string | DS1, DS2 (scraped) |
| `publication_date` | string (year) | DS1, DS3 |
| `img_url` | string / null | DS2 only |
| `rating_avg` | float | DS1 pre-computed, DS3 computed from ratings.csv |
| `rating_count` | int | DS1 pre-computed, DS3 computed from ratings.csv |
| `category` | string | DS1 (decoded from IDs), DS2 (scraped plain text) |

---

## Project structure

```
etl_airflow/
├── dags/
│   └── library_etl_dag.py      <- Airflow 3 DAG (TaskFlow API)
├── etl/
│   └── pipeline.py             <- Pure ETL logic (no Airflow dependency)
├── data/
│   ├── bronze/                 <- raw inputs + intermediate transforms
│   └── silver/                 <- final output
├── logs/                       <- Airflow task logs (auto-created)
├── requirements.txt            <- beautifulsoup4, pydantic, requests
├── docker-compose.yml
└── README.md
```

---

## Quick start

### 1 — Download the source data

The raw bronze files are hosted on Google Drive. A download script is included:

```bash
bash download_data.sh
```

This installs `gdown` if needed and downloads the full folder directly into `data/bronze/`. You should end up with:

```
data/bronze/library.db
data/bronze/books.csv
data/bronze/ratings.csv
```

### 2 — Start Airflow

```bash
# Set file ownership for mounted volumes
echo "AIRFLOW_UID=$(id -u)" > .env

# Initialise the metadata DB and create the admin user (run once)
docker compose up airflow-init

# Start webserver + scheduler
docker compose up -d
```

### 3 — Trigger the pipeline

Open the Airflow UI at http://localhost:8080 (admin / admin), unpause the `library_etl` DAG and trigger a run. Alternatively, trigger it from the CLI:

```bash
docker compose exec airflow-scheduler airflow dags trigger library_etl
```

The scrape task will create `data/bronze/books_to_scrape.json` automatically. The final output appears at `data/silver/library_cleaned.csv` once the pipeline completes.
