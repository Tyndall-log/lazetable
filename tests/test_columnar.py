from __future__ import annotations

import json
import pickle
import sqlite3
from pathlib import Path

import pytest

from lazetable import ArtifactBuilderBase, BuildPolicy, LazyTable
from lazetable.migrate import migrate_final
from lazetable.sqlite_store import SQLiteArtifactStore

BIG = 100_000  # 50행 × 100 kB → 큰 칸 자동 판정(평균 > 1 KiB, 합 > 4 MiB)


def _row(i: int) -> dict:
    return {
        "id": f"r{i:03d}",
        "n": i,
        "f": i / 3,
        "ok": i % 2 == 0,
        "maybe": None if i % 3 else i,
        "big": (f"{i:03d}" * (BIG // 3)) if i % 7 else None,
        "doc": {"i": i, "tags": ["a", "b"], "pad": "x" * BIG},
        "mixed": [1, "a", 2.5][i % 3],
        "nested": {"k": [i, i + 1]},
    }


class BigRows(ArtifactBuilderBase):
    artifact_name = "big_rows"
    artifact_version = "v1"
    unique_keys = [("id",)]

    def prepare_table(
        self, *, parent_rows=None, build_context=None, sandbox_registry=None, seed_plan=None
    ):
        return [{"i": i} for i in range(50)]

    def transform_row(
        self, row, *, row_idx, parent_rows, build_context, sandbox_registry=None, seed_plan=None
    ):
        return _row(row["i"])


def _expected(i: int) -> dict:
    return {**_row(i), "__sources__": [i]}


@pytest.fixture()
def built(tmp_path: Path) -> Path:
    result = BigRows().build(storage_root=tmp_path, policy=BuildPolicy())
    return result.table.path


def test_lazy_columns_are_chosen_and_compressed(built: Path) -> None:
    store = SQLiteArtifactStore(built / "artifact.sqlite")
    columns = store.final_columns()
    assert set(columns.lazy_names) == {"big", "doc"}
    spec = columns.by_name["big"]
    assert spec.codec == "zstd" and spec.stored_bytes < spec.raw_bytes / 10
    with sqlite3.connect(built / "artifact.sqlite") as connection:
        tables = {r[0] for r in connection.execute("SELECT name FROM sqlite_master")}
    assert "final_output_rows" not in tables
    assert {f"final_col_{columns.by_name[n].sql}" for n in ("big", "doc")} <= tables


def test_open_reads_inline_and_rows_fetch_lazy(built: Path) -> None:
    table = LazyTable.open(built)
    assert "big" not in table.table.column_names
    assert "big" in table.column_names and "__row_order__" not in table.column_names
    assert table.table.column("ok").type == "bool"
    assert table.table.column("nested").to_pylist()[0] == {"k": [0, 1]}
    rows = [row.as_dict() for row in table]
    assert rows == [_expected(i) for i in range(50)]
    assert table[13].as_dict() == _expected(13)
    assert table[7]["big"] is None and table[8].big == _row(8)["big"]


def test_slices_filters_and_load_columns_follow_row_order(built: Path) -> None:
    table = LazyTable.open(built)
    part = table[10:40:3]
    assert [row.as_dict() for row in part] == [_expected(i) for i in range(10, 40, 3)]
    loaded = part.load_columns(["big"])
    assert loaded.table.column("big").to_pylist() == [_row(i)["big"] for i in range(10, 40, 3)]
    assert [row.as_dict() for row in loaded] == [_expected(i) for i in range(10, 40, 3)]
    full = LazyTable.open(built, prefetch=True)
    assert full.lazy_column_names == ()
    assert [row.as_dict() for row in full] == [_expected(i) for i in range(50)]
    index = table.to_dataset_index(where={"ok": True}, fields=["id", "doc"])
    assert [r.as_dict() for r in index] == [
        {"id": f"r{i:03d}", "doc": _row(i)["doc"]} for i in range(0, 50, 2)
    ]


def test_table_pickles_and_reads_lazy_after_unpickle(built: Path) -> None:
    table = LazyTable.open(built)[5:8]
    restored = pickle.loads(pickle.dumps(table))
    assert [row.as_dict() for row in restored] == [_expected(i) for i in range(5, 8)]


def test_final_rows_match_journal(built: Path) -> None:
    store = SQLiteArtifactStore(built / "artifact.sqlite")
    rows = store.final_rows()
    assert [{k: v for k, v in r.items() if k != "__unique_key__"} for r in rows] == [
        _expected(i) for i in range(50)
    ]


def _to_old_format(sqlite_path: Path) -> list[dict]:
    """schema 3 파일을 0.7 형식(final_output_rows, 행 JSON)으로 되돌린다."""

    rows = SQLiteArtifactStore(sqlite_path).final_rows()
    connection = sqlite3.connect(sqlite_path)
    with connection:
        for (name,) in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'final_%'"
        ).fetchall():
            connection.execute(f'DROP TABLE "{name}"')
        connection.execute(
            "CREATE TABLE final_output_rows (row_order INTEGER PRIMARY KEY, "
            "unique_key TEXT NOT NULL UNIQUE, row_json TEXT NOT NULL)"
        )
        connection.executemany(
            "INSERT INTO final_output_rows VALUES(?, ?, ?)",
            [
                (i, json.dumps(r["__unique_key__"], sort_keys=True, separators=(",", ":")),
                 json.dumps(r, ensure_ascii=False, sort_keys=True, separators=(",", ":")))
                for i, r in enumerate(rows)
            ],
        )
        (meta,) = connection.execute("SELECT metadata_json FROM artifact").fetchone()
        meta = json.loads(meta)
        meta.pop("final_columns")
        connection.execute("UPDATE artifact SET metadata_json=?", (json.dumps(meta),))
        connection.execute("UPDATE schema_info SET value='2' WHERE key='schema_version'")
    connection.close()
    return rows


def test_migrate_old_format_keeps_rows(built: Path) -> None:
    sqlite_path = built / "artifact.sqlite"
    before = _to_old_format(sqlite_path)
    with pytest.raises(ValueError, match="migrate"):
        LazyTable.open(built)
    result = migrate_final(built, log=lambda *_: None)
    assert result["mismatched_rows"] == 0
    assert set(result["lazy_columns"]) == {"big", "doc"}
    assert SQLiteArtifactStore(sqlite_path).final_rows() == before
    assert [row.as_dict() for row in LazyTable.open(built)] == [_expected(i) for i in range(50)]
    with pytest.raises(ValueError, match="final_output_rows"):
        migrate_final(built, log=lambda *_: None)


def test_explicit_lazy_columns_and_all_inline(tmp_path: Path) -> None:
    store = SQLiteArtifactStore(tmp_path / "artifact.sqlite")
    store.initialize_build(
        artifact_name="toy", artifact_version="v1", build_signature="s",
        signature_payload={}, dependencies=[],
    )
    rows = [{"__unique_key__": [i], "id": i, "text": "t" * i} for i in range(5)]
    store.finalize(rows=rows, metadata={}, statistics={}, content_hash="h", lazy_columns=["text"])
    assert store.final_columns().lazy_names == ("text",)
    assert store.final_rows() == rows
    store.finalize(rows=rows, metadata={}, statistics={}, content_hash="h", lazy_columns=())
    assert store.final_columns().lazy_names == ()
    assert store.final_rows() == rows
