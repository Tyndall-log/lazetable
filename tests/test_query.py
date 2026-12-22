from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from lazetable import ArtifactBuilderBase, BuildPolicy, LazyTable

BIG = 100_000


def _row(i: int) -> dict:
    return {
        "id": f"r{i:03d}",
        "source": ["a", "b", "c"][i % 3],
        "n": i,
        "ok": i % 2 == 0,
        "empty": None,
        "big": f"{i:03d}" * (BIG // 3),
        "doc": {"i": i, "pad": "x" * BIG},
    }


class Rows(ArtifactBuilderBase):
    artifact_name = "q_rows"
    artifact_version = "v1"
    unique_keys = [("id",)]
    index_columns = ["source", ("source", "n"), "empty"]

    def prepare_table(self, *, parent_rows=None, build_context=None, sandbox_registry=None, seed_plan=None):
        return [{"i": i} for i in range(60)]

    def transform_row(self, row, *, row_idx, parent_rows, build_context, sandbox_registry=None, seed_plan=None):
        return _row(row["i"])


class Other(ArtifactBuilderBase):
    artifact_name = "q_other"
    artifact_version = "v1"
    unique_keys = [("id",)]

    def prepare_table(self, *, parent_rows=None, build_context=None, sandbox_registry=None, seed_plan=None):
        return [{"i": i} for i in range(0, 60, 2)]

    def transform_row(self, row, *, row_idx, parent_rows, build_context, sandbox_registry=None, seed_plan=None):
        return {"id": f"r{row['i']:03d}", "label": f"L{row['i']}"}


@pytest.fixture()
def table(tmp_path: Path) -> LazyTable:
    return Rows().build(storage_root=tmp_path, policy=BuildPolicy()).table


def test_indexes_created(table: LazyTable) -> None:
    connection = sqlite3.connect(table.path / "artifact.sqlite")
    names = {r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    connection.close()
    assert {"final_idx_000", "final_idx_001"} <= names  # 값 없는 칸(empty)은 건너뜀
    assert table.meta["final_indexes"] == [["source"], ["source", "n"], ["empty"]]
    plan = table.query("EXPLAIN QUERY PLAN SELECT * FROM rows WHERE source = 'a'")
    assert "final_idx" in " ".join(str(v) for v in plan.column("detail").to_pylist())


def test_query_group_and_lazy_columns(table: LazyTable) -> None:
    out = table.query("SELECT source, count(*) AS c FROM rows GROUP BY source ORDER BY source")
    assert out.to_pylist() == [{"source": s, "c": 20} for s in "abc"]
    out = table.query("SELECT json_extract(doc, '$.i') AS i, length(big) AS b FROM rows WHERE n = ?", [7])
    assert out.to_pylist() == [{"i": 7, "b": len(_row(7)["big"])}]


def test_where_keeps_order_and_payload_rows(table: LazyTable) -> None:
    picked = table.where("source = ? AND ok AND n < 30", ["a"])
    assert [r["n"] for r in picked] == [0, 6, 12, 18, 24]
    assert picked[1]["doc"]["i"] == 6
    again = picked.where("n > 10")  # 거른 표에서 다시 거르기
    assert [r["n"] for r in again] == [12, 18, 24]


def test_get(table: LazyTable) -> None:
    assert table.get("r005")["n"] == 5
    assert table.get(source="b", n=4)["id"] == "r004"
    assert table.get("nope", default=None) is None
    with pytest.raises(KeyError):
        table.get("nope")
    with pytest.raises(ValueError):
        table.get(source="a")
    with pytest.raises(TypeError):
        table.get()


def test_read_only(table: LazyTable) -> None:
    with pytest.raises(sqlite3.OperationalError):
        table.query("DELETE FROM final_rows")


def test_attach(tmp_path: Path, table: LazyTable) -> None:
    other = Other().build(storage_root=tmp_path, policy=BuildPolicy()).table
    out = table.query(
        "SELECT r.n, o.label FROM rows r JOIN other o ON o.id = r.id WHERE r.source = 'a' AND r.n < 30 ORDER BY r.n",
        attach={"other": other},
    )
    assert out.to_pylist() == [{"n": n, "label": f"L{n}"} for n in (0, 6, 12, 18, 24)]
    assert [r["n"] for r in table.where("id IN (SELECT id FROM other) AND n < 5", attach={"other": other})] == [0, 2, 4]


def test_rows_unchanged(table: LazyTable) -> None:
    row = table[3]
    assert "__row_order__" not in row.as_dict()
    assert row["big"] == _row(3)["big"]
    assert "__row_order__" not in table.column_names


class Bad(Rows):
    artifact_name = "q_bad"
    index_columns = ["big"]


def test_bad_index_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="큰 칸"):
        Bad().build(storage_root=tmp_path, policy=BuildPolicy())
