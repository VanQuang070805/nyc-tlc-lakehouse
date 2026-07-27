from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_required_directories_exist():
    required = [
        'config',
        'data/bronze',
        'data/silver',
        'data/gold',
        'ingestion/airbyte',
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
    ]
    for relative in required:
        assert (ROOT / relative).is_file(), relative


def test_secret_file_is_not_present():
    assert not (ROOT / '.env').exists()
