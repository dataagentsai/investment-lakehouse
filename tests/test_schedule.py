"""The schedule triggers and the metadata store must agree. Run: pytest -q"""
import json
import pathlib
import re

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SQL = (ROOT / "sql" / "metadata_store.sql").read_text()


@pytest.mark.parametrize("group, hour, run_medallion, datasets", [
    ("reference", 18, False, {"bloomberg", "refinitiv", "account_master"}),
    ("prices", 19, False, {"ice"}),
    ("positions", 22, True, {"custodian"}),
])
def test_trigger_matches_group(group, hour, run_medallion, datasets):
    trigger = json.loads((ROOT / "adf" / "triggers" / f"tr_{group}.json").read_text())["properties"]
    params = trigger["pipelines"][0]["parameters"]
    assert trigger["typeProperties"]["recurrence"]["schedule"]["hours"] == [hour]
    assert (params["load_group"], params["run_medallion"]) == (group, run_medallion)
    assert set(re.findall(rf"\(\s*'(\w+)',[^)\n]*'{group}'\)", SQL)) == datasets
