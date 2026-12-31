from pathlib import Path

from checks import load_sources, load_tables, validate, validate_tables

CONFIG = Path(__file__).parents[1] / "config"


def test_landing_metadata_is_valid():
    assert validate(load_sources(CONFIG / "landing_sources.yml")) == []


def test_silver_metadata_is_valid():
    assert validate_tables(load_tables(CONFIG / "silver.yml")) == []


def test_every_silver_table_has_a_landing_source():
    landed = {f"bronze_{s['name']}" for s in load_sources(CONFIG / "landing_sources.yml")}
    for table in load_tables(CONFIG / "silver.yml"):
        assert table["source"] in landed, f"{table['name']} reads {table['source']}, which nothing loads"


def test_no_environment_is_hard_coded():
    for file in CONFIG.glob("*.yml"):
        assert "workspace.learn" not in file.read_text(), f"use {{schema}} in {file.name}"


def test_a_typo_is_caught():
    bad = [{"name": "x", "type": "api", "ulr": "https://a.test"}]
    assert validate(bad) == ["x: unknown setting 'ulr'", "x: 'url' is missing"]