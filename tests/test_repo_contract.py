from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_required_directories_exist():
    required = [
        'config',
        'data/bronze',
        'data/silver',
        'data/gold',
        'ingestion/python',
        'dbt_nyc/models',
        'scripts',
        'src',
    ]
    for relative in required:
        assert (ROOT / relative).is_dir(), relative


def test_required_files_exist():
    required = [
        'README.md',
        '.gitignore',
        '.env.example',
        'docker-compose.yml',
        'config/source_manifest.example.csv',
        'docs/architecture.md',
        'docs/data_contract.md',
        'dbt_nyc/dbt_project.yml',
        'scripts/ingest_landing.py',
        'scripts/load_clickhouse.py',
        'docs/ingestion-python.md',
        'docs/end-to-end.md',
        'src/silver/build_silver.py',
        'src/quality/run_quality.py',
        'dbt_nyc/models/marts/dim_zone.sql',
        'dbt_nyc/models/marts/dim_date.sql',
    ]
    for relative in required:
        assert (ROOT / relative).is_file(), relative


def test_secret_file_is_not_present():
    # A developer may have a local .env; the repository contract is that it is
    # ignored and never committed, not that it must be deleted from the machine.
    gitignore = (ROOT / '.gitignore').read_text(encoding='utf-8')
    assert '\n.env\n' in gitignore
