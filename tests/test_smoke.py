"""Smoke tests that do not need a Spark cluster.

They cover upload validation, the registry, storage, download links and the
preparation operation list.
Run with:  python -m pytest tests/ -q      (or: python tests/test_smoke.py)
"""

from __future__ import annotations

import io
import re
import sys
import tempfile
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from cloudspark.app import create_app  # noqa: E402
from cloudspark.config import Settings  # noqa: E402
from cloudspark.db import Database  # noqa: E402
from cloudspark.jobs.prep import DEFAULT_OPS, OP_LABELS  # noqa: E402
from cloudspark.runner import _redact  # noqa: E402
from cloudspark.storage import LocalStorage  # noqa: E402
from cloudspark.validate import ValidationError, validate  # noqa: E402

SAMPLE = """InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,CustomerID,Country
536365,85123A,WHITE HANGING HEART T-LIGHT HOLDER,6,2010-12-01 08:26:00,2.55,17850,United Kingdom
536365,71053,WHITE METAL LANTERN,6,2010-12-01 08:26:00,3.39,17850,United Kingdom
536366,22633,HAND WARMER UNION JACK,6,2010-12-01 08:28:00,1.85,17850,United Kingdom
"""


def test_validate_csv():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "retail.csv"
        path.write_text(SAMPLE)
        info = validate(path, "retail.csv", 10)
        assert info["format"] == "csv"
        assert info["columns"][0] == "InvoiceNo"
        assert info["rows_estimate"] >= 2


def test_validate_rejects_unknown_extension():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "notes.docx"
        path.write_text("x")
        try:
            validate(path, "notes.docx", 10)
        except ValidationError:
            return
        raise AssertionError("expected a ValidationError")


def test_database_roundtrip():
    with tempfile.TemporaryDirectory() as tmp:
        db = Database(Path(tmp) / "test.db")
        dataset = db.add_dataset(name="demo", filename="demo.csv", fmt="csv", storage_key="k", size_bytes=10)
        assert db.get_dataset(dataset["id"])["name"] == "demo"
        job = db.add_job(job_type="profile", dataset_id=dataset["id"], params={})
        db.update_job(job["id"], state="completed", duration_s=1.5, metrics={"metrics": {"rows": 3}})
        stored = db.get_job(job["id"])
        assert stored["state"] == "completed"
        assert stored["metrics"]["metrics"]["rows"] == 3
        assert db.job_counts()["completed"] == 1


def test_storage_roundtrip():
    with tempfile.TemporaryDirectory() as tmp:
        storage = LocalStorage(Path(tmp))
        size = storage.save_bytes(b"a,b\n1,2\n", "datasets/x/raw.csv")
        assert size == 8
        assert storage.exists("datasets/x/raw.csv")
        assert storage.read_bytes("datasets/x/raw.csv") == b"a,b\n1,2\n"
        assert storage.spark_uri("datasets/x/raw.csv").startswith("file://")


def test_preparation_operations_defined():
    assert len(DEFAULT_OPS) >= 2
    for name in DEFAULT_OPS:
        assert name in OP_LABELS


def _rejected(text: str) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "bad.csv"
        path.write_text(text)
        try:
            validate(path, "bad.csv", 10)
        except ValidationError as exc:
            return str(exc)
    raise AssertionError("expected a ValidationError")


def test_validate_rejects_malformed_csv():
    assert "line 3" in _rejected("a,b,c\n1,2,3\n1,2\n")
    assert "4 field(s)" in _rejected("a,b,c\n1,2,3,4\n")
    # a bad record far beyond the sampled block is found too
    assert "malformed" in _rejected("a,b,c\n" + "1,2,3\n" * 400_000 + "1,2\n")


def test_validate_accepts_quoted_fields():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "ok.csv"
        path.write_text('a,b\n"x, y","two\nlines"\n\n3,"7"" FRAME"\n')
        info = validate(path, "ok.csv", 10)
        assert info["rows_estimate"] == 2
        assert info["sample_rows"][0]["a"] == "x, y"


def test_download_links_work():
    """The key shown on a job page downloads a file, and a folder as a zip."""

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        settings = Settings(local_storage_dir=root / "my store", log_dir=root / "logs", db_path=root / "t.db")
        settings.ensure_dirs()
        app = create_app(settings)
        client, services = app.test_client(), app.extensions["cloudspark"]
        storage, db = services["storage"], services["db"]
        storage.save_bytes(b"{}", "jobs/j1/profile.json")
        storage.save_bytes(b"one", "jobs/j1/rules/part-0.parquet")
        storage.save_bytes(b"two", "jobs/j1/rules-other/part-0.parquet")
        (root / "secret.txt").write_text("outside")
        dataset = db.add_dataset(name="d", filename="d.csv", fmt="csv", storage_key="k", size_bytes=1)
        job = db.add_job(job_type="profile", dataset_id=dataset["id"], params={})
        outputs = {"profile": storage.spark_uri("jobs/j1/profile.json"), "rules": storage.spark_uri("jobs/j1/rules")}
        db.update_job(job["id"], state="completed", metrics={"metrics": {}, "outputs": outputs})

        page = client.get(f"/jobs/{job['id']}").get_data(as_text=True)
        links = sorted(set(re.findall(r'href="(/download/[^"]+)"', page)))
        assert len(links) == 2, links
        assert client.get(links[0]).data == b"{}"
        archive = zipfile.ZipFile(io.BytesIO(client.get(links[1]).data))
        assert archive.namelist() == ["part-0.parquet"]
        assert client.get("/download/jobs/none").status_code == 404
        assert client.get("/download/..%2Fsecret.txt").status_code == 404


def test_storage_credentials_are_not_logged():
    logged = " ".join(_redact(["--conf", "spark.hadoop.fs.s3a.secret.key=hunter2", "--name", "x"]))
    assert "hunter2" not in logged and "--name x" in logged


if __name__ == "__main__":
    for name, function in sorted(globals().items()):
        if name.startswith("test_") and callable(function):
            function()
            print(f"ok  {name}")
