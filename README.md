# GlobalMart: Consumer Electronics Analytics on Azure

[![Evaluate](https://github.com/aaisha-aamina/globalmart-bda-cw2/actions/workflows/evaluate.yml/badge.svg)](https://github.com/aaisha-aamina/globalmart-bda-cw2/actions/workflows/evaluate.yml)

Coursework 2 for 6DATA006W.1 Big Data Analytics, University of Westminster.

| | |
|---|---|
| Student ID | 20521439 |
| Terminal digit (D0) | 9 |
| Track | ODD: Consumer Electronics Sales |
| Video | [Demo video, 2 min 49 s](https://universityofwestminster-my.sharepoint.com/:v:/r/personal/w2052143_westminster_ac_uk/_layouts/15/stream.aspx?id=%2Fpersonal%2Fw2052143_westminster_ac_uk%2FDocuments%2FGlobalMart%20demo.mp4&share=cQqsqFEEkpauTY8-QKeSTjuGEgUDCLMZkRmBSht6wNz83tEetg) (University of Westminster sign-in needed) |

The project turns one Kaggle file into a lakehouse, a live stream, a product
database with a dashboard, and a checked machine learning and AI summary step.

## Architecture

```mermaid
flowchart LR
    CSV[Kaggle CSV] --> B[Bronze] --> S[Silver] --> G[Gold]
    S --> H[Price history<br/>SCD Type 2]
    CSV --> P[producer.py<br/>simulated events] --> EH[Event Hubs] --> SA[Stream Analytics] --> SS[streaming-sink] --> F[Azure Function<br/>alerts]
    S --> ADX[Azure Data Explorer<br/>KQL]
    S --> C[Cosmos DB] --> D[Streamlit dashboard]
    CSV --> ML[Azure AutoML]
    S --> L[gpt-4.1-mini<br/>JSON summary] --> CS[Content Safety]
```

Bronze, Silver, Gold and the price history are Delta tables in ADLS Gen2.
PySpark runs on the laptop and writes to Azure.

| Folder | Contents |
|---|---|
| `phase1_lakehouse/` | Bronze, Silver, Gold, SCD Type 2 MERGE, RDD and DataFrame plans |
| `phase2_streaming/` | Event producer, Stream Analytics query, Blob-triggered Function |
| `phase3_serving/` | Cosmos DB loading and RU benchmark, KQL queries, dashboard |
| `phase4_mlops/` | AutoML data and feature importance, AI summary, safety tests |
| `tests/` | 57 tests that need no Azure account or keys |
| `.github/workflows/evaluate.yml` | Lint and tests on every push |
| `data/raw/` | The original Kaggle file, never changed |
| `data/processed/` | Files made from it by the scripts |

## Dataset

| | |
|---|---|
| Name | [Consumer Electronics Sales Dataset](https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset) |
| Publisher | Rabie El Kharoua (`rabieelkharoua`) on Kaggle |
| Date accessed | 30 December 2026 |
| Licence | CC BY 4.0 |
| Native file | `consumer_electronics_sales_data.csv` |
| Size | 9,000 rows, 9 columns, no missing values |
| Native columns | `ProductID`, `ProductCategory`, `ProductBrand`, `ProductPrice`, `CustomerAge`, `CustomerGender`, `PurchaseFrequency`, `CustomerSatisfaction`, `PurchaseIntent` |
| SHA-256 | `0dae140074c01ed65de238de5214298f3fe15c3ea88d149f3f0a6242625f377e` |

### Download and check the data

The file is already in `data/raw/`. To download it again:

1. Sign in to Kaggle, open the dataset link above and click **Download**.
2. Extract the ZIP and put the CSV in `data/raw/`. Do not open and save it in
   Excel, because that can change the values.
3. Check that it is the same file. The result must match the SHA-256 above
   (PowerShell shows it in capital letters):

```powershell
Get-FileHash data\raw\consumer_electronics_sales_data.csv -Algorithm SHA256
```

### Raw to Silver mapping

`phase1_lakehouse/03_silver.py` makes these columns and keeps all nine native
ones.

| Silver column | Source | Type |
|---|---|---|
| `record_id` | File name and row number | Derived |
| `product_id` | `ProductID` | Native |
| `category` | `ProductCategory` | Native |
| `primary_metric`, `scd_value` | `ProductPrice` | Native |
| `secondary_metric` | `CustomerSatisfaction`, 1 to 5 | Native |
| `target_label` | `PurchaseIntent`, 0 or 1 | Native |
| `summary_context` | A sentence built from brand, category, price and satisfaction | Derived |
| `event_timestamp` | Not in the Kaggle file | **Simulated** |

Kaggle does not name the currency, so prices are in published currency units.

### Simulated and synthetic data

The Kaggle file has no dates, price changes or live events. These parts are
made by fixed rules with seed `20521439`, and are labelled in the data.

| Data | Rule |
|---|---|
| `event_timestamp` in Silver | A time between 1 October and 29 December 2026 (UTC), chosen from `record_id` and the seed |
| Price changes | 500 products: 450 move by 1% to 10%, 50 stay the same. All start on 30 December 2026 |
| Streaming events | Simulated: event type, latency, time and order. From Kaggle: product, category and `metric_value`, which is (satisfaction - 3) / 2 |
| Safety test prompts | Nine prompts written for the test, not from customers |

## Setup

Made with Windows 10, Python 3.11.9 and Java 17. Run every command from the
project folder.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Only for Phase 1 on Windows:** Spark also needs `winutils.exe` and
`hadoop.dll` (Hadoop 3.3) in `C:\hadoop\bin`.

### Run without Azure

```powershell
python -m unittest discover tests
ruff check .
streamlit run phase3_serving/app.py
python phase2_streaming/producer.py --dry-run
python phase4_mlops/llm_inference.py --show-prompt
python phase4_mlops/feature_importance.py
```

The dashboard opens at http://localhost:8501. Without Cosmos DB, choose
**Saved copy (Parquet)** on the page. It reads
`data/processed/cosmos_products.parquet`.

### Run with Azure

Create a file called `.env` in the project folder. Git ignores it, so the keys
stay private. Only fill in the services you use.

```text
AZURE_STORAGE_ACCOUNT=
AZURE_STORAGE_KEY=
EVENTHUB_NAME=
EVENTHUB_CONNECTION_STRING=
COSMOS_ENDPOINT=
COSMOS_KEY=
COSMOS_READ_KEY=
FOUNDRY_ENDPOINT=
FOUNDRY_DEPLOYMENT=
FOUNDRY_KEY=
CONTENT_SAFETY_ENDPOINT=
CONTENT_SAFETY_KEY=
```

| Step | Azure service needed | Run |
|---|---|---|
| 1. Lakehouse | ADLS Gen2 with containers `bronze`, `silver`, `gold` | `02_bronze.py`, `03_silver.py`, `04_gold.py`, `05_scd2.py`, `06_spark_plans.py`, in that order |
| 2. Streaming | Event Hubs, Stream Analytics with `window_query.asaql`, container `streaming-sink`, and the Function in `alert_function/` | `producer.py --minutes 5` |
| 3. Cosmos DB | Database `globalmart`, container `products`, partition key `/product_id` | `cosmos_load.py`, `cosmos_benchmark.py`, `cosmos_export.py`, then `app.py` with Streamlit |
| 4. KQL | Azure Data Explorer free cluster | `adx_export.py`, then `adx_create_table.kql` and `adx_queries.kql` in the cluster |
| 5. AutoML | Azure Machine Learning workspace | `prepare_automl_data.py`, then a classification job in the studio with target `PurchaseIntent` |
| 6. AI summary | Microsoft Foundry with `gpt-4.1-mini` | `llm_inference.py` |
| 7. Safety tests | Azure AI Content Safety | `content_safety.py` |

Event Hubs and Stream Analytics charge while they exist. Delete them after use.

## Main results

| Phase | Result |
|---|---|
| 1 | 9,000 rows kept and 0 rejected. The MERGE closed 450 old prices and added 450 new ones in one step |
| 2 | Four replays sent 3,000 events each, with 0 failed. Three of them were processed into 464 window rows, all matching a separate calculation |
| 3 | Point read 1.00 RU, single-partition query 2.82 RU, cross-partition query 13.30 RU |
| 4 | AutoML champion (LightGBM): 95.7% accuracy and 0.955 AUC on 1,800 unseen records |
| 4 | The AI summary passed the schema and grounding checks. 10 of 10 safety decisions were as expected, after a second check was added for a prompt that Azure missed |

## Limits

- Each product has one record, so the data cannot show real change over time.
- The alert and safety thresholds are coursework settings, not company policy.
- The model shows patterns in this dataset, not what causes people to buy.
