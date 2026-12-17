"""옛 완성 행(``final_output_rows``, 행 JSON)을 칸별 SQL 열(schema 3)로 바꾼다.

다시 빌드하지 않고 ``artifact.sqlite`` 안에서만 바꾼다. 저널·payload·content_hash는 그대로.

    python -m lazetable.migrate <artifact 폴더 또는 artifact.sqlite> [--lazy-columns a,b] [--no-vacuum]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any, Sequence

from .columnar import UNIQUE_KEY, LazyColumnsOption, write_final
from .sqlite_store import SQLITE_SCHEMA_VERSION, SQLiteArtifactStore


def _row_digest(row: dict[str, Any], names: Sequence[str]) -> bytes:
    normalized = {name: row.get(name) for name in names}
    normalized[UNIQUE_KEY] = row.get(UNIQUE_KEY)
    encoded = json.dumps(normalized, ensure_ascii=False, sort_keys=True).encode()
    return hashlib.blake2b(encoded, digest_size=16).digest()


def migrate_final(
    path: str | Path,
    *,
    lazy_columns: LazyColumnsOption = "auto",
    vacuum: bool = True,
    verify: bool = True,
    log: Any = print,
) -> dict[str, Any]:
    sqlite_path = Path(path)
    if sqlite_path.is_dir():
        sqlite_path = sqlite_path / "artifact.sqlite"
    started = time.perf_counter()
    connection = sqlite3.connect(sqlite_path)
    try:
        tables = {
            row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if "final_output_rows" not in tables:
            raise ValueError(f"옛 완성 행 표(final_output_rows)가 없음: {sqlite_path}")
        status, metadata_json = connection.execute(
            "SELECT status, metadata_json FROM artifact WHERE singleton=1"
        ).fetchone()
        if status != "completed":
            raise ValueError(f"완성되지 않은 artifact: {sqlite_path}")
        metadata = json.loads(metadata_json)

        rows: list[dict[str, Any]] = []
        keys: list[str] = []
        for order, (row_order, unique_key, row_json) in enumerate(
            connection.execute(
                "SELECT row_order, unique_key, row_json FROM final_output_rows ORDER BY row_order"
            )
        ):
            if row_order != order:
                raise ValueError(f"row_order가 0부터 연속이 아님: {row_order} (기대 {order})")
            rows.append(json.loads(row_json))
            keys.append(unique_key)
        log(f"읽기 {len(rows):,}행 {time.perf_counter() - started:.1f} s")

        names = sorted({key for row in rows for key in row if key != UNIQUE_KEY})
        digests = [_row_digest(row, names) for row in rows] if verify else []

        tick = time.perf_counter()
        connection.execute("BEGIN")
        specs = write_final(connection, rows, keys, lazy_columns=lazy_columns)
        metadata["final_columns"] = [asdict(spec) for spec in specs]
        connection.execute(
            "UPDATE artifact SET metadata_json=? WHERE singleton=1",
            (json.dumps(metadata, ensure_ascii=False, sort_keys=True, separators=(",", ":")),),
        )
        connection.execute(
            "INSERT INTO schema_info(key, value) VALUES('schema_version', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(SQLITE_SCHEMA_VERSION),),
        )
        connection.execute("COMMIT")
        del rows
        log(f"쓰기 {time.perf_counter() - tick:.1f} s")
        for spec in specs:
            if spec.storage == "lazy":
                log(
                    f"  큰 칸 {spec.name}: {spec.raw_bytes / 1e6:,.0f} MB → "
                    f"{spec.stored_bytes / 1e6:,.0f} MB"
                )
        if vacuum:
            tick = time.perf_counter()
            connection.execute("VACUUM")
            log(f"VACUUM {time.perf_counter() - tick:.1f} s")
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()

    result: dict[str, Any] = {
        "path": str(sqlite_path),
        "rows": len(keys),
        "lazy_columns": [spec.name for spec in specs if spec.storage == "lazy"],
        "file_bytes": sqlite_path.stat().st_size,
    }
    if verify:
        tick = time.perf_counter()
        migrated = SQLiteArtifactStore(sqlite_path).final_rows()
        mismatched = [
            index
            for index, (row, digest) in enumerate(zip(migrated, digests, strict=True))
            if _row_digest(row, names) != digest
        ]
        result["mismatched_rows"] = len(mismatched)
        if mismatched:
            raise ValueError(f"변환 뒤 행이 다름: {len(mismatched)}행, 처음 {mismatched[:5]}")
        log(f"검증 {len(migrated):,}행 일치 {time.perf_counter() - tick:.1f} s")
    result["seconds"] = round(time.perf_counter() - started, 1)
    return result


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m lazetable.migrate", description=__doc__)
    parser.add_argument("paths", nargs="+", help="artifact 폴더 또는 artifact.sqlite")
    parser.add_argument("--lazy-columns", default="auto", help="auto 또는 쉼표로 나눈 칸 이름")
    parser.add_argument("--no-vacuum", action="store_true")
    parser.add_argument("--no-verify", action="store_true")
    args = parser.parse_args(argv)
    lazy: LazyColumnsOption = (
        "auto" if args.lazy_columns == "auto" else [n for n in args.lazy_columns.split(",") if n]
    )
    for path in args.paths:
        result = migrate_final(
            path, lazy_columns=lazy, vacuum=not args.no_vacuum, verify=not args.no_verify
        )
        print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
