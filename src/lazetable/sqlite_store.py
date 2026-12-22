"""SQLite 기반 LazeTable artifact metadata 저장소."""

from __future__ import annotations

import json
import hashlib
import sqlite3
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any, Iterator, Sequence
from urllib.parse import quote

if TYPE_CHECKING:
    from .columnar import FinalColumns


SQLITE_SCHEMA_VERSION = 3
# 1: 처음 판. 2: payloads.byte_offset(묶음 payload 시작 위치, NULL이면 파일 전체).
# 3: 완성 행을 칸별 SQL 열로(final_rows + final_col_*, columnar.py). 1·2는 빌드 저널만 이어 쓸 수 있고,
#    완성본을 열려면 ``python -m lazetable.migrate``로 바꾼다.
SUPPORTED_SQLITE_SCHEMA_VERSIONS = (1, 2, 3)


def _sqlite_uri(path: PurePath, query: str) -> str:
    """경로를 SQLite URI로 바꾼다.

    UNC(``\\\\host\\share``)는 authority로 해석되지 않도록 빈 authority 뒤에 두고
    (``file:////host/share``), Windows 확장 경로 접두사(``\\\\?\\``)는 제거한다.
    ``?``, ``#``, ``%``와 비ASCII 문자는 percent-encoding한다.
    """

    raw = str(path)
    if raw.startswith("\\\\?\\UNC\\"):
        path = type(path)("\\\\" + raw[len("\\\\?\\UNC\\") :])
    elif raw.startswith("\\\\?\\"):
        path = type(path)(raw[len("\\\\?\\") :])
    posix = path.as_posix()
    encoded = quote(posix, safe="/:")
    if posix.startswith("/"):
        location = f"//{encoded}"
    elif path.drive:
        location = f"///{encoded}"
    else:
        location = encoded
    return f"file:{location}?{query}"


def _has_column(connection: sqlite3.Connection, table: str, column: str) -> bool:
    return any(row[1] == column for row in connection.execute(f"PRAGMA table_info({table})"))


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _encode(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _decode(value: str | None, default: Any) -> Any:
    return default if value is None else json.loads(value)


@dataclass(frozen=True, slots=True)
class PayloadRecord:
    field_name: str
    payload_id: str
    relative_path: str
    status: str
    size_bytes: int
    sha256: str
    byte_offset: int | None = None  # 묶음 payload면 묶음 파일 안 시작 위치(길이는 size_bytes)


@dataclass(frozen=True, slots=True)
class StoredArtifact:
    artifact_name: str
    artifact_version: str
    build_signature: str
    phase: str
    status: str
    source_row_count: int
    output_row_count: int
    content_hash: str | None
    metadata: dict[str, Any]


class SQLiteArtifactStore:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def _connect(self, *, read_only: bool = False, immutable: bool = False) -> sqlite3.Connection:
        if read_only:
            query = "mode=ro"
            if immutable:
                query += "&immutable=1"
            connection = sqlite3.connect(
                _sqlite_uri(self.path, query),
                uri=True,
                timeout=30.0,
            )
            connection.execute("PRAGMA query_only=ON")
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(self.path, timeout=30.0)
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.row_factory = sqlite3.Row
        return connection

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def initialize_schema(self) -> None:
        with self.transaction() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS schema_info (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS artifact (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    artifact_name TEXT NOT NULL,
                    artifact_version TEXT NOT NULL,
                    build_signature TEXT NOT NULL,
                    signature_payload_json TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    status TEXT NOT NULL,
                    source_row_count INTEGER NOT NULL DEFAULT 0,
                    output_row_count INTEGER NOT NULL DEFAULT 0,
                    content_hash TEXT,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    completed_at TEXT
                );

                CREATE TABLE IF NOT EXISTS dependencies (
                    position INTEGER PRIMARY KEY,
                    artifact_name TEXT NOT NULL,
                    artifact_version TEXT NOT NULL,
                    manifest_hash TEXT,
                    join_json TEXT
                );

                CREATE TABLE IF NOT EXISTS source_rows (
                    source_idx INTEGER PRIMARY KEY,
                    source_key TEXT,
                    source_hash TEXT,
                    status TEXT NOT NULL,
                    output_count INTEGER NOT NULL DEFAULT 0,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    started_at TEXT,
                    completed_at TEXT
                );

                CREATE TABLE IF NOT EXISTS raw_output_rows (
                    source_idx INTEGER NOT NULL,
                    output_idx INTEGER NOT NULL,
                    unique_key TEXT NOT NULL UNIQUE,
                    row_json TEXT NOT NULL,
                    PRIMARY KEY (source_idx, output_idx),
                    FOREIGN KEY (source_idx) REFERENCES source_rows(source_idx)
                        ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS payloads (
                    source_idx INTEGER NOT NULL,
                    output_idx INTEGER NOT NULL,
                    field_name TEXT NOT NULL,
                    payload_id TEXT NOT NULL,
                    relative_path TEXT NOT NULL,
                    status TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    byte_offset INTEGER,
                    PRIMARY KEY (source_idx, output_idx, field_name),
                    FOREIGN KEY (source_idx, output_idx)
                        REFERENCES raw_output_rows(source_idx, output_idx)
                        ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS failures (
                    source_idx INTEGER PRIMARY KEY,
                    error_type TEXT NOT NULL,
                    message TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    FOREIGN KEY (source_idx) REFERENCES source_rows(source_idx)
                        ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS statistics (
                    namespace TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value_json TEXT NOT NULL,
                    PRIMARY KEY (namespace, key)
                );

                CREATE TABLE IF NOT EXISTS build_plans (
                    stage INTEGER PRIMARY KEY,
                    plan_hash TEXT NOT NULL,
                    unit_count INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS source_rows_status_idx
                    ON source_rows(status);
                CREATE INDEX IF NOT EXISTS payloads_relative_path_idx
                    ON payloads(relative_path);
                """
            )
            if not _has_column(connection, "payloads", "byte_offset"):  # 1판 파일을 이어 쓸 때
                connection.execute("ALTER TABLE payloads ADD COLUMN byte_offset INTEGER")
            connection.execute(
                "INSERT INTO schema_info(key, value) VALUES('schema_version', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(SQLITE_SCHEMA_VERSION),),
            )

    def validate_schema(self, *, read_only: bool = False) -> int:
        """지원하는 schema인지 보고 그 판 번호를 돌려준다."""

        connection = self._connect(read_only=read_only, immutable=read_only)
        try:
            row = connection.execute(
                "SELECT value FROM schema_info WHERE key='schema_version'"
            ).fetchone()
            if row is None or int(row["value"]) not in SUPPORTED_SQLITE_SCHEMA_VERSIONS:
                raise ValueError(
                    f"unsupported SQLite artifact schema: {None if row is None else row['value']}"
                )
            return int(row["value"])
        finally:
            connection.close()

    def initialize_build(
        self,
        *,
        artifact_name: str,
        artifact_version: str,
        build_signature: str,
        signature_payload: dict[str, Any],
        dependencies: Sequence[dict[str, Any]],
    ) -> None:
        self.initialize_schema()
        now = _now()
        with self.transaction() as connection:
            existing = connection.execute("SELECT build_signature FROM artifact").fetchone()
            if existing is not None and existing["build_signature"] != build_signature:
                raise ValueError("partial artifact signature mismatch")
            connection.execute(
                """
                INSERT INTO artifact(
                    singleton, artifact_name, artifact_version, build_signature,
                    signature_payload_json, phase, status, created_at, updated_at
                ) VALUES(1, ?, ?, ?, ?, 'preparing', 'building', ?, ?)
                ON CONFLICT(singleton) DO UPDATE SET updated_at=excluded.updated_at
                """,
                (
                    artifact_name,
                    artifact_version,
                    build_signature,
                    _encode(signature_payload),
                    now,
                    now,
                ),
            )
            connection.execute("DELETE FROM dependencies")
            connection.executemany(
                """
                INSERT INTO dependencies(
                    position, artifact_name, artifact_version, manifest_hash, join_json
                ) VALUES(?, ?, ?, ?, ?)
                """,
                [
                    (
                        position,
                        item["artifact_name"],
                        item["artifact_version"],
                        item.get("manifest_hash"),
                        _encode(item.get("join")) if item.get("join") is not None else None,
                    )
                    for position, item in enumerate(dependencies)
                ],
            )

    def artifact(self, *, read_only: bool = False) -> StoredArtifact | None:
        connection = self._connect(read_only=read_only, immutable=read_only)
        try:
            row = connection.execute("SELECT * FROM artifact WHERE singleton=1").fetchone()
            if row is None:
                return None
            return StoredArtifact(
                artifact_name=row["artifact_name"],
                artifact_version=row["artifact_version"],
                build_signature=row["build_signature"],
                phase=row["phase"],
                status=row["status"],
                source_row_count=int(row["source_row_count"]),
                output_row_count=int(row["output_row_count"]),
                content_hash=row["content_hash"],
                metadata=_decode(row["metadata_json"], {}),
            )
        finally:
            connection.close()

    def set_phase(self, phase: str) -> None:
        with self.transaction() as connection:
            connection.execute(
                "UPDATE artifact SET phase=?, updated_at=? WHERE singleton=1",
                (phase, _now()),
            )

    def ensure_source_rows(self, count: int) -> None:
        with self.transaction() as connection:
            connection.executemany(
                "INSERT OR IGNORE INTO source_rows(source_idx, status) VALUES(?, 'pending')",
                [(index,) for index in range(count)],
            )
            connection.execute(
                "UPDATE artifact SET source_row_count=?, phase='transforming', updated_at=? "
                "WHERE singleton=1",
                (count, _now()),
            )

    def check_plan(self, stage: int, plan_hash: str, unit_count: int) -> None:
        """단계의 묶음 계획을 기록한다. 이미 있으면(재개) 같은지 확인하고 다르면 오류다."""

        with self.transaction() as connection:
            row = connection.execute(
                "SELECT plan_hash, unit_count FROM build_plans WHERE stage=?", (stage,)
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO build_plans VALUES(?, ?, ?)", (stage, plan_hash, unit_count)
                )
            elif row["plan_hash"] != plan_hash or int(row["unit_count"]) != unit_count:
                raise ValueError(
                    f"partial artifact plan mismatch at stage {stage}: "
                    f"stored {row['plan_hash'][:12]}({row['unit_count']}) != {plan_hash[:12]}({unit_count})"
                )

    def completed_sources(self) -> set[int]:
        connection = self._connect(read_only=True)
        try:
            return {
                int(row["source_idx"])
                for row in connection.execute(
                    "SELECT source_idx FROM source_rows WHERE status='completed'"
                )
            }
        finally:
            connection.close()

    def failed_sources(self) -> set[int]:
        connection = self._connect(read_only=True)
        try:
            return {
                int(row["source_idx"])
                for row in connection.execute(
                    "SELECT source_idx FROM source_rows WHERE status='failed'"
                )
            }
        finally:
            connection.close()

    def completed_unique_keys(self) -> set[str]:
        connection = self._connect(read_only=True)
        try:
            return {
                str(row["unique_key"])
                for row in connection.execute(
                    """
                    SELECT output.unique_key
                    FROM raw_output_rows AS output
                    JOIN source_rows AS source USING(source_idx)
                    WHERE source.status='completed'
                    """
                )
            }
        finally:
            connection.close()

    def clear_failure(self, source_idx: int) -> None:
        with self.transaction() as connection:
            connection.execute("DELETE FROM failures WHERE source_idx=?", (source_idx,))
            connection.execute(
                "UPDATE source_rows SET status='pending' WHERE source_idx=?", (source_idx,)
            )

    def commit_source(
        self,
        source_idx: int,
        rows: Sequence[tuple[int, str, dict[str, Any], Sequence[PayloadRecord]]],
    ) -> None:
        now = _now()
        with self.transaction() as connection:
            connection.execute("DELETE FROM raw_output_rows WHERE source_idx=?", (source_idx,))
            for output_idx, unique_key, row, payload_records in rows:
                connection.execute(
                    "INSERT INTO raw_output_rows VALUES(?, ?, ?, ?)",
                    (source_idx, output_idx, unique_key, _encode(row)),
                )
                connection.executemany(
                    "INSERT INTO payloads(source_idx, output_idx, field_name, payload_id, "
                    "relative_path, status, size_bytes, sha256, byte_offset) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            source_idx,
                            output_idx,
                            payload.field_name,
                            payload.payload_id,
                            payload.relative_path,
                            payload.status,
                            payload.size_bytes,
                            payload.sha256,
                            payload.byte_offset,
                        )
                        for payload in payload_records
                    ],
                )
            connection.execute("DELETE FROM failures WHERE source_idx=?", (source_idx,))
            connection.execute(
                """
                UPDATE source_rows
                SET status='completed', output_count=?, attempts=attempts+1,
                    completed_at=?, started_at=COALESCE(started_at, ?)
                WHERE source_idx=?
                """,
                (len(rows), now, now, source_idx),
            )

    def mark_failed(self, source_idx: int, error: BaseException) -> None:
        now = _now()
        with self.transaction() as connection:
            connection.execute(
                "UPDATE source_rows SET status='failed', attempts=attempts+1, "
                "started_at=COALESCE(started_at, ?) WHERE source_idx=?",
                (now, source_idx),
            )
            connection.execute(
                """
                INSERT INTO failures VALUES(?, ?, ?, ?)
                ON CONFLICT(source_idx) DO UPDATE SET
                    error_type=excluded.error_type,
                    message=excluded.message,
                    occurred_at=excluded.occurred_at
                """,
                (source_idx, type(error).__name__, str(error), now),
            )

    def raw_rows(self) -> list[dict[str, Any]]:
        connection = self._connect(read_only=True)
        try:
            return [
                _decode(row["row_json"], {})
                for row in connection.execute(
                    "SELECT row_json FROM raw_output_rows ORDER BY source_idx, output_idx"
                )
            ]
        finally:
            connection.close()

    def finalize(
        self,
        *,
        rows: Sequence[dict[str, Any]],
        metadata: dict[str, Any],
        statistics: dict[str, dict[str, Any]],
        content_hash: str,
        lazy_columns: Any = "auto",
        index_columns: Any = (),
    ) -> None:
        from .columnar import normalize_index_columns, write_final

        indexes = normalize_index_columns(index_columns)

        now = _now()
        with self.transaction() as connection:
            specs = write_final(
                connection,
                rows,
                [_encode(row.get("__unique_key__", index)) for index, row in enumerate(rows)],
                lazy_columns=lazy_columns,
                index_columns=indexes,
            )
            connection.execute("DELETE FROM statistics")
            connection.executemany(
                "INSERT INTO statistics VALUES(?, ?, ?)",
                [
                    (namespace, key, _encode(value))
                    for namespace, values in statistics.items()
                    for key, value in values.items()
                ],
            )
            stored_metadata = {
                **metadata,
                "final_columns": [asdict(spec) for spec in specs],
                "final_indexes": [list(key) for key in indexes],
            }
            connection.execute(
                """
                UPDATE artifact
                SET phase='completed', status='completed', output_row_count=?,
                    content_hash=?, metadata_json=?, updated_at=?, completed_at=?
                WHERE singleton=1
                """,
                (len(rows), content_hash, _encode(stored_metadata), now, now),
            )

    def final_columns(self) -> "FinalColumns":
        from .columnar import FinalColumns, specs_from_metadata

        artifact = self.artifact(read_only=True)
        specs = None if artifact is None else specs_from_metadata(artifact.metadata)
        if specs is None:
            raise ValueError(
                f"옛 완성 행 형식(행 JSON)이라 열 수 없음: {self.path} "
                "→ python -m lazetable.migrate <artifact 폴더>"
            )
        return FinalColumns(self.path, specs)

    def final_rows(self) -> list[dict[str, Any]]:
        """모든 완성 행(``__unique_key__`` 포함, 모든 칸). 검증·테스트용."""

        from .columnar import ROW_ORDER

        columns = self.final_columns()
        table = columns.read_inline_table(with_row_order=True)
        rows = table.to_pylist()
        orders = [row[ROW_ORDER] for row in rows]
        try:
            lazy = columns.fetch(columns.lazy_names, orders) if columns.lazy_names else {}
        finally:
            columns.close()
        connection = columns.open_connection()
        try:
            keys = [
                _decode(row[0], None)
                for row in connection.execute("SELECT unique_key FROM final_rows ORDER BY row_order")
            ]
        finally:
            connection.close()
        result = []
        for index, row in enumerate(rows):
            row.pop(ROW_ORDER)
            for name, values in lazy.items():
                row[name] = values[index]
            columns.decode_row(row, skip=lazy)
            row["__unique_key__"] = keys[index]
            result.append(row)
        return result

    def statistics(self) -> dict[str, dict[str, Any]]:
        connection = self._connect(read_only=True, immutable=True)
        try:
            result: dict[str, dict[str, Any]] = {}
            for row in connection.execute(
                "SELECT namespace, key, value_json FROM statistics ORDER BY namespace, key"
            ):
                result.setdefault(row["namespace"], {})[row["key"]] = _decode(
                    row["value_json"], None
                )
            return result
        finally:
            connection.close()

    def dependencies(self) -> list[dict[str, Any]]:
        connection = self._connect(read_only=True, immutable=True)
        try:
            return [
                {
                    "artifact_name": row["artifact_name"],
                    "artifact_version": row["artifact_version"],
                    "manifest_hash": row["manifest_hash"],
                    "join": _decode(row["join_json"], None),
                }
                for row in connection.execute("SELECT * FROM dependencies ORDER BY position")
            ]
        finally:
            connection.close()

    def referenced_payload_paths(self) -> set[str]:
        connection = self._connect(read_only=True)
        try:
            return {
                str(row["relative_path"])
                for row in connection.execute("SELECT relative_path FROM payloads")
                if str(row["relative_path"]).startswith("payload/")
            }
        finally:
            connection.close()

    def remove_orphan_payloads(self, artifact_dir: Path) -> int:
        payload_root = artifact_dir / "payload"
        if not payload_root.is_dir():
            return 0
        referenced = self.referenced_payload_paths()
        removed = 0
        for path in payload_root.rglob("*"):
            if not path.is_file():
                continue
            relative = path.relative_to(artifact_dir).as_posix()
            if relative not in referenced:
                path.unlink()
                removed += 1
        for directory in sorted(
            (path for path in payload_root.rglob("*") if path.is_dir()),
            key=lambda path: len(path.parts),
            reverse=True,
        ):
            if not any(directory.iterdir()):
                directory.rmdir()
        return removed

    def packed_payload_slots(self) -> list[Any]:
        """커밋된 묶음 payload 구간(재개 때 같은 바이트를 다시 쓰지 않도록 ``PackWriter``에 알려 준다)."""

        from .artifacts import PackedSlot

        connection = self._connect()
        try:
            if not _has_column(connection, "payloads", "byte_offset"):
                return []
            return [
                PackedSlot(
                    row["relative_path"],
                    int(row["byte_offset"]),
                    int(row["size_bytes"]),
                    row["sha256"],
                )
                for row in connection.execute(
                    "SELECT DISTINCT relative_path, byte_offset, size_bytes, sha256 FROM payloads "
                    "WHERE byte_offset IS NOT NULL AND relative_path LIKE 'payload/%'"
                )
            ]
        finally:
            connection.close()

    def validate_payloads(self, artifact_dir: Path, *, verify_hash: bool = True) -> int:
        """이 artifact 안 payload가 있고 크기·sha256이 맞는지 본다. 묶음 payload는 그 구간만 본다.

        같은 구간을 여러 행이 가리키면(중복 제거) 한 번만 센다. 돌려주는 값은 확인한 파일·구간 수다.
        """

        connection = self._connect(read_only=True)
        checked = 0
        try:
            offset_column = (
                "byte_offset"
                if _has_column(connection, "payloads", "byte_offset")
                else "NULL AS byte_offset"
            )
            for row in connection.execute(
                f"SELECT DISTINCT relative_path, size_bytes, sha256, {offset_column} FROM payloads "
                "WHERE relative_path LIKE 'payload/%'"
            ):
                path = artifact_dir / row["relative_path"]
                if not path.is_file():
                    raise FileNotFoundError(f"payload is missing: {path}")
                size = int(row["size_bytes"])
                offset = row["byte_offset"]
                if offset is None:
                    if size != path.stat().st_size:
                        raise ValueError(f"payload size mismatch: {path}")
                elif int(offset) + size > path.stat().st_size:
                    raise ValueError(
                        f"packed payload is truncated: {path} offset={offset} size={size}"
                    )
                if verify_hash:
                    digest = hashlib.sha256()
                    with path.open("rb") as handle:
                        remaining = None if offset is None else size
                        if offset is not None:
                            handle.seek(int(offset))
                        while remaining is None or remaining > 0:
                            chunk = handle.read(
                                1024 * 1024 if remaining is None else min(remaining, 1024 * 1024)
                            )
                            if not chunk:
                                break
                            digest.update(chunk)
                            if remaining is not None:
                                remaining -= len(chunk)
                    if digest.hexdigest() != row["sha256"]:
                        where = "" if offset is None else f" offset={offset}"
                        raise ValueError(f"payload hash mismatch: {path}{where}")
                checked += 1
        finally:
            connection.close()
        return checked

    def checkpoint_and_close(self) -> None:
        connection = self._connect()
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            connection.close()
