import json

import pytest

from lhgov.cli import main


def test_validate_config():
    assert main(["validate-config"]) == 0


@pytest.mark.db
def test_demo_end_to_end(db_params, tmp_path, monkeypatch):
    monkeypatch.setenv("LHGOV_DEMO_DB", db_params.dbname + "_demo")
    code = main(["demo", "--workdir", str(tmp_path / "work"), "--out", str(tmp_path / "out")])
    summary = json.loads((tmp_path / "out" / "demo_summary.json").read_text(encoding="utf-8"))
    assert code == 0 and summary["all_seeded_defects_caught"]
    statuses = [g["status"] for g in summary["gates"]]
    assert statuses.count("blocked") == 2
    assert summary["client_rows_only_it"] is True
    assert summary["delayed_rows"] < summary["rates_rows"]
    assert summary["refdata"]["resolve_SYNBX_day2"] == summary["refdata"]["resolve_SYNB_day1"]
    assert summary["refdata"]["SYNC_sector_day1"] != summary["refdata"]["SYNC_sector_day2"]
    assert (tmp_path / "out" / "lineage.md").exists() and (tmp_path / "out" / "demo_report.md").exists()
