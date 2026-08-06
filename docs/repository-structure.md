# Repository structure

The rebuild is grouped by pipeline responsibility. Each responsibility has one
canonical entry point, so the execution path is easy to understand and test.

## Target structure

```text
nyc-lakehouse/
├── ingestion/
│   └── python/                         # source -> MinIO Bronze
├── processing/
│   └── silver/                         # Python cleaning -> Silver Iceberg
├── validation/                         # DQ, reconciliation and governance
│   └── governance/
├── dbt_nyc/                            # Gold star-schema transformations
│   ├── models/staging/
│   ├── models/marts/
│   ├── macros/
│   └── tests/
├── scripts/                            # orchestration and service commands
├── config/                             # versioned pipeline rules
├── clickhouse/                          # external-view configuration
├── powerbi/                             # BI connection guide
├── docs/                                # architecture, contracts and runbooks
├── tests/                               # Python contract and unit tests
├── data/                                # local placeholders only
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Canonical responsibilities

| Responsibility | Canonical file/folder |
|---|---|
| Python Bronze ingestion | `ingestion/python/ingest_landing.py` |
| Silver cleaning and Iceberg write | `processing/silver/build_silver.py` |
| Silver validation and reconciliation | `validation/validate_silver_iceberg.py` |
| Governance audit log | `validation/governance/audit_log.py` |
| Full orchestration | `scripts/run_pipeline.ps1` |
| Gold dbt models | `dbt_nyc/models/staging/` and `dbt_nyc/models/marts/` |
| Gold Iceberg publication | `scripts/publish_gold_iceberg.py` |
| ClickHouse external views | `scripts/register_minio_views.py` |

## Layer ownership

```text
Source files
  -> ingestion/python/       -> MinIO Bronze (raw objects)
  -> processing/silver/      -> MinIO Silver Apache Iceberg
  -> dbt_nyc/                -> Gold dim/fact transformations
  -> scripts/publish_gold_iceberg.py
                              -> MinIO Gold Apache Iceberg
  -> scripts/register_minio_views.py
                              -> ClickHouse external views
  -> Power BI / BI
```

The active Gold models are `dim_date`, `dim_zone`, `dim_vendor`,
`dim_rate_code`, `dim_payment` and `fact_trip`. No Airbyte compatibility layer,
duplicate ingestion script, or obsolete local warehouse loader is part of the
rebuild.
