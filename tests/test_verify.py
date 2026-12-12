import json

from telemetry.verify import committed_files


def test_committed_files_ignores_uncommitted(tmp_path):
    meta = tmp_path / "_spark_metadata"
    meta.mkdir()
    (meta / "0").write_text("v1\n" + json.dumps({"path": f"file://{tmp_path}/a.parquet",
                                                  "action": "add"}))
    (meta / "1").write_text("v1\n" + json.dumps({"path": f"file://{tmp_path}/b.parquet",
                                                  "action": "add"}))
    (tmp_path / "orphan.parquet").write_text("from a batch that crashed")
    assert committed_files(tmp_path) == [f"{tmp_path}/a.parquet", f"{tmp_path}/b.parquet"]
