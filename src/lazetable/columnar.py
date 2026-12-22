"""완성 행을 칸별 SQL 열로 저장하고 읽는다(SQLite schema 3).

- 본 표 ``final_rows(row_order, unique_key, c0000, ...)``: 가벼운 칸.
- 큰 칸 표 ``final_col_<sql>(row_order, value)``: 큰 칸 하나마다 zstd 압축 BLOB.
- 칸 목록은 ``artifact.metadata_json``의 ``"final_columns"``.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable, Literal, Mapping, Sequence

import pyarrow as pa

UNIQUE_KEY = "__unique_key__"
ROW_ORDER = "__row_order__"
LAZY_MIN_AVG_BYTES = 1024
LAZY_MIN_TOTAL_BYTES = 4 * 1024 * 1024
ZSTD_LEVEL = 3
_CHUNK = 900  # SQLite 변수 개수 상한(999) 아래

LazyColumnsOption = Literal["auto"] | Sequence[str]

_SQL_TYPE = {
    "bool": "INTEGER",
    "int": "INTEGER",
    "float": "REAL",
    "str": "TEXT",
    "bytes": "BLOB",
    "json": "TEXT",
}
_ARROW_TYPE = {
    "null": pa.null(),
    "bool": pa.bool_(),
    "int": pa.int64(),
    "float": pa.float64(),
    "str": pa.string(),
    "bytes": pa.binary(),
    "json": pa.string(),
}


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    name: str
    sql: str
    kind: str  # null | bool | int | float | str | bytes | json
    storage: str  # inline | lazy
    codec: str | None = None
    non_null: int = 0
    raw_bytes: int = 0
    stored_bytes: int = 0

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ColumnSpec":
        return cls(**{key: payload.get(key) for key in cls.__slots__ if key in payload})


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _value_kind(value: Any) -> str | None:
    if value is None:
        return None
    kind = type(value)
    if kind is bool:
        return "bool"
    if kind is int:
        return "int" if -(2**63) <= value < 2**63 else "json"
    if kind is float:
        return "float"
    if kind is str:
        return "str"
    if kind is bytes:
        return "bytes"
    return "json"


def column_kind(values: Iterable[Any]) -> str:
    kinds: set[str] = set()
    for value in values:
        kind = _value_kind(value)
        if kind is None:
            continue
        kinds.add(kind)
        if kind == "json" or len(kinds) > 1:
            return "json"
    return kinds.pop() if kinds else "null"


def _encode_inline(kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "bool":
        return int(value)
    if kind == "json":
        return _json_dumps(value)
    return value


def _to_bytes(kind: str, value: Any) -> bytes:
    if kind == "bytes":
        return value
    if kind == "str":
        return value.encode("utf-8")
    return _json_dumps(value).encode("utf-8")


def _from_bytes(kind: str, data: bytes) -> Any:
    if kind == "bytes":
        return data
    text = data.decode("utf-8")
    return text if kind == "str" else json.loads(text)


def _decode_inline(kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "bool":
        return bool(value)
    if kind == "json":
        return json.loads(value)
    return value


def _compress_chunk(values: list[bytes]) -> list[bytes]:
    import zstandard

    compressor = zstandard.ZstdCompressor(level=ZSTD_LEVEL, write_content_size=True)
    return [compressor.compress(value) for value in values]


def plan_columns(
    rows: Sequence[Mapping[str, Any]], *, lazy_columns: LazyColumnsOption = "auto"
) -> list[ColumnSpec]:
    names = sorted({key for row in rows for key in row if key != UNIQUE_KEY})
    explicit = None if lazy_columns == "auto" else set(lazy_columns)
    if explicit is not None and (unknown := explicit - set(names)):
        raise ValueError(f"lazy_columns에 없는 칸: {sorted(unknown)}")
    specs: list[ColumnSpec] = []
    for position, name in enumerate(names):
        values = [row.get(name) for row in rows]
        kind = column_kind(values)
        non_null = sum(value is not None for value in values)
        raw_bytes = 0
        if kind in ("str", "bytes"):
            raw_bytes = sum(len(value) for value in values if value is not None)
        elif kind == "json":
            raw_bytes = sum(len(_json_dumps(value)) for value in values if value is not None)
        if explicit is not None:
            lazy = name in explicit
            if lazy and kind not in ("str", "bytes", "json"):
                raise ValueError(f"큰 칸은 str·bytes·json만 가능: {name} ({kind})")
        else:
            lazy = (
                kind in ("str", "bytes", "json")
                and non_null > 0
                and raw_bytes / non_null > LAZY_MIN_AVG_BYTES
                and raw_bytes > LAZY_MIN_TOTAL_BYTES
            )
        specs.append(
            ColumnSpec(
                name=name,
                sql=f"c{position:04d}",
                kind=kind,
                storage="lazy" if lazy else "inline",
                codec="zstd" if lazy else None,
                non_null=non_null,
                raw_bytes=raw_bytes,
            )
        )
    return specs


def drop_final_tables(connection: sqlite3.Connection) -> None:
    names = [
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND (name='final_rows' OR name LIKE 'final_col_%' OR name='final_output_rows')"
        )
    ]
    for name in names:
        connection.execute(f'DROP TABLE "{name}"')


def write_final(
    connection: sqlite3.Connection,
    rows: Sequence[Mapping[str, Any]],
    unique_keys: Sequence[str],
    *,
    lazy_columns: LazyColumnsOption = "auto",
    index_columns: Sequence[Sequence[str]] = (),
    threads: int | None = None,
) -> list[ColumnSpec]:
    """옛 완성 표를 지우고 새 표를 만든다. 호출하는 쪽 트랜잭션 안에서 쓴다."""

    specs = plan_columns(rows, lazy_columns=lazy_columns)
    index_sql = plan_indexes(specs, index_columns)
    drop_final_tables(connection)
    inline = [spec for spec in specs if spec.storage == "inline" and spec.kind != "null"]
    column_sql = "".join(f", {spec.sql} {_SQL_TYPE[spec.kind]}" for spec in inline)
    connection.execute(
        "CREATE TABLE final_rows (row_order INTEGER PRIMARY KEY, "
        f"unique_key TEXT NOT NULL UNIQUE{column_sql})"
    )
    placeholders = ", ".join("?" for _ in range(len(inline) + 2))
    connection.executemany(
        f"INSERT INTO final_rows VALUES({placeholders})",
        (
            (index, unique_keys[index], *(_encode_inline(s.kind, row.get(s.name)) for s in inline))
            for index, row in enumerate(rows)
        ),
    )
    for name, columns in index_sql:
        connection.execute(f"CREATE INDEX {name} ON final_rows({', '.join(columns)})")
    workers = threads or min(16, os.cpu_count() or 4)
    out: list[ColumnSpec] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for spec in specs:
            if spec.storage != "lazy":
                out.append(spec)
                continue
            orders = [index for index, row in enumerate(rows) if row.get(spec.name) is not None]
            raw = [_to_bytes(spec.kind, rows[index][spec.name]) for index in orders]
            chunks = [raw[start : start + 512] for start in range(0, len(raw), 512)]
            compressed = [value for part in pool.map(_compress_chunk, chunks) for value in part]
            del raw, chunks
            connection.execute(
                f"CREATE TABLE final_col_{spec.sql} "
                "(row_order INTEGER PRIMARY KEY, value BLOB NOT NULL)"
            )
            connection.executemany(
                f"INSERT INTO final_col_{spec.sql} VALUES(?, ?)", zip(orders, compressed)
            )
            stored = sum(len(value) for value in compressed)
            del compressed
            out.append(
                ColumnSpec(**{**asdict(spec), "stored_bytes": stored})
            )
    return out


def normalize_index_columns(index_columns: Iterable[Any]) -> list[tuple[str, ...]]:
    """``"a"`` 또는 ``("a", "b")`` 목록 → 튜플 목록(중복 제거, 순서 유지)."""

    out: list[tuple[str, ...]] = []
    for item in index_columns:
        key = (item,) if isinstance(item, str) else tuple(item)
        if not key or not all(isinstance(name, str) and name for name in key):
            raise ValueError(f"index_columns 항목이 잘못됨: {item!r}")
        if key not in out:
            out.append(key)
    return out


def plan_indexes(
    specs: Sequence[ColumnSpec], index_columns: Iterable[Any]
) -> list[tuple[str, tuple[str, ...]]]:
    """선언된 인덱스 → (SQL 인덱스 이름, SQL 열 이름들). 본 표(가벼운 칸)만 가능."""

    by_name = {spec.name: spec for spec in specs}
    planned: list[tuple[str, tuple[str, ...]]] = []
    for position, key in enumerate(normalize_index_columns(index_columns)):
        columns: list[str] = []
        for name in key:
            spec = by_name.get(name)
            if spec is None:
                raise ValueError(f"index_columns에 없는 칸: {name}")
            if spec.storage != "inline":
                raise ValueError(f"큰 칸(lazy)에는 인덱스를 둘 수 없음: {name}")
            if spec.kind == "null":
                continue  # 값이 하나도 없는 칸은 SQL 열이 없다
            columns.append(spec.sql)
        if columns:
            planned.append((f"final_idx_{position:03d}", tuple(columns)))
    return planned


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _unz(blob: bytes | None) -> bytes | None:
    if blob is None:
        return None
    import zstandard

    return zstandard.ZstdDecompressor().decompress(blob)


def _unz_text(blob: bytes | None) -> str | None:
    data = _unz(blob)
    return None if data is None else data.decode("utf-8")


def view_sql(specs: Sequence[ColumnSpec], *, schema: str, view: str) -> str:
    """논리 칸 이름으로 된 임시 뷰. 큰 칸은 ``row_order``로 붙이고 풀어서 보인다."""

    select = [f"r.row_order AS {_quote(ROW_ORDER)}", f"r.unique_key AS {_quote(UNIQUE_KEY)}"]
    joins: list[str] = []
    for spec in specs:
        if spec.storage == "inline":
            value = "NULL" if spec.kind == "null" else f"r.{spec.sql}"
        else:
            alias = f"l_{spec.sql}"
            joins.append(
                f" LEFT JOIN {schema}.final_col_{spec.sql} AS {alias} ON {alias}.row_order = r.row_order"
            )
            raw = f"{alias}.value"
            if spec.codec == "zstd":
                value = f"unz({raw})" if spec.kind == "bytes" else f"unz_text({raw})"
            else:
                value = raw
        select.append(f"{value} AS {_quote(spec.name)}")
    return (
        f"CREATE TEMP VIEW {_quote(view)} AS SELECT {', '.join(select)} "
        f"FROM {schema}.final_rows AS r{''.join(joins)}"
    )


class FinalColumns:
    """완성 artifact의 칸 정보와 큰 칸 읽기. pickle 가능(연결은 프로세스·스레드마다 새로 연다)."""

    def __init__(
        self,
        sqlite_path: str | Path | None,
        specs: Sequence[ColumnSpec],
        *,
        extra_json: Iterable[str] = (),
    ) -> None:
        self.sqlite_path = None if sqlite_path is None else str(sqlite_path)
        self.specs = tuple(specs)
        self.by_name = {spec.name: spec for spec in self.specs}
        self.lazy_names = tuple(spec.name for spec in self.specs if spec.storage == "lazy")
        self.extra_json = frozenset(extra_json)
        # Arrow에 JSON 글로 든 칸(행으로 꺼낼 때 푼다): 큰 json 칸 + 타입이 섞여 Arrow 값으로 못 만든
        # 가벼운 json 칸(read_inline_table이 더함) + 조인으로 붙은 부모의 그런 칸.
        self.json_names = (
            frozenset(
                spec.name for spec in self.specs if spec.kind == "json" and spec.storage == "lazy"
            )
            | self.extra_json
        )
        self._local = threading.local()

    @classmethod
    def json_only(cls, names: Iterable[str]) -> "FinalColumns":
        return cls(None, (), extra_json=names)

    def with_extra_json(self, names: Iterable[str]) -> "FinalColumns":
        return FinalColumns(self.sqlite_path, self.specs, extra_json=self.extra_json | set(names))

    def __getstate__(self) -> dict[str, Any]:
        return {"sqlite_path": self.sqlite_path, "specs": self.specs, "extra_json": self.extra_json}

    def __setstate__(self, state: Mapping[str, Any]) -> None:
        self.__init__(state["sqlite_path"], state["specs"], extra_json=state["extra_json"])

    def open_connection(self) -> sqlite3.Connection:
        from .sqlite_store import _sqlite_uri

        if self.sqlite_path is None:
            raise ValueError("SQLite 경로가 없는 칸 정보")
        return sqlite3.connect(
            _sqlite_uri(Path(self.sqlite_path), "mode=ro&immutable=1"),
            uri=True,
            check_same_thread=False,
        )

    def connection(self) -> sqlite3.Connection:
        """큰 칸 읽기용 연결(스레드·프로세스마다 하나, 재사용). ``close``로 닫는다."""

        connection = getattr(self._local, "connection", None)
        if connection is None or getattr(self._local, "pid", None) != os.getpid():
            connection = self.open_connection()
            self._local.connection = connection
            self._local.pid = os.getpid()
        return connection

    def close(self) -> None:
        """이 스레드의 큰 칸 연결을 닫는다."""

        connection = getattr(self._local, "connection", None)
        if connection is not None:
            connection.close()
            self._local.connection = None

    def open_query_connection(
        self, *, view: str = "rows", attach: Mapping[str, "FinalColumns"] | None = None
    ) -> sqlite3.Connection:
        """읽기 전용 질의 연결. 이 표는 ``view``, ``attach``의 각 표는 그 이름의 뷰로 보인다.

        - 칸 이름은 논리 이름(인용 필요: ``"[payload_ref]mesh"``), ``__row_order__``·``__unique_key__`` 포함.
        - 큰 칸은 풀어서(str·json은 글, bytes는 BLOB) 보인다. 쓰지 않는 큰 칸은 풀지 않는다.
        - ``unz(blob)``·``unz_text(blob)`` 함수와 SQLite JSON 함수를 쓸 수 있다.
        """

        from .sqlite_store import _sqlite_uri

        connection = self.open_connection()
        try:
            connection.create_function("unz", 1, _unz, deterministic=True)
            connection.create_function("unz_text", 1, _unz_text, deterministic=True)
            connection.execute(view_sql(self.specs, schema="main", view=view))
            for index, (name, other) in enumerate((attach or {}).items()):
                if other.sqlite_path is None:
                    raise ValueError(f"SQLite 경로가 없는 표는 붙일 수 없음: {name}")
                if name == view:
                    raise ValueError(f"뷰 이름이 겹침: {name}")
                schema = f"a{index}"
                connection.execute(
                    f"ATTACH DATABASE ? AS {schema}",
                    (_sqlite_uri(Path(other.sqlite_path), "mode=ro&immutable=1"),),
                )
                connection.execute(view_sql(other.specs, schema=schema, view=name))
            connection.execute("PRAGMA query_only=1")
        except BaseException:
            connection.close()
            raise
        return connection

    def _decompressor(self) -> Any:
        decompressor = getattr(self._local, "decompressor", None)
        if decompressor is None:
            import zstandard

            decompressor = zstandard.ZstdDecompressor()
            self._local.decompressor = decompressor
        return decompressor

    def _decode_lazy(self, spec: ColumnSpec, blob: bytes) -> bytes:
        return self._decompressor().decompress(blob) if spec.codec == "zstd" else blob

    def read_inline_table(self, *, with_row_order: bool) -> pa.Table:
        inline = [spec for spec in self.specs if spec.storage == "inline"]
        stored = [spec for spec in inline if spec.kind != "null"]
        select = ", ".join(["row_order", *(spec.sql for spec in stored)])
        connection = self.open_connection()
        try:
            rows = connection.execute(f"SELECT {select} FROM final_rows ORDER BY row_order").fetchall()
        finally:
            connection.close()
        count = len(rows)
        columns = list(zip(*rows)) if rows else [()] * (len(stored) + 1)
        by_sql = {spec.sql: columns[i + 1] for i, spec in enumerate(stored)}
        arrays: dict[str, pa.Array] = {}
        for spec in inline:
            if spec.kind == "null":
                arrays[spec.name] = pa.nulls(count)
                continue
            values = by_sql[spec.sql]
            if spec.kind == "bool":
                values = [None if v is None else bool(v) for v in values]
            if spec.kind == "json":
                # 가벼운 json 칸은 예전처럼 Python 값에서 Arrow 타입을 추론한다. 안 되면 글로 두고 행에서 푼다.
                decoded = [None if v is None else json.loads(v) for v in values]
                try:
                    arrays[spec.name] = pa.array(decoded)
                    continue
                except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError):
                    self.extra_json = self.extra_json | {spec.name}
                    self.json_names = self.json_names | {spec.name}
            arrays[spec.name] = pa.array(values, type=_ARROW_TYPE[spec.kind])
        if with_row_order:
            arrays[ROW_ORDER] = pa.array(columns[0], type=pa.int64())
        return pa.table(arrays)

    def fetch(self, names: Sequence[str], row_orders: Sequence[int]) -> dict[str, list[Any]]:
        """큰 칸 값(풀어서 Python 값)을 ``row_orders`` 순서로."""

        result: dict[str, list[Any]] = {}
        connection = self.connection()
        for name in names:
            spec = self.by_name[name]
            found: dict[int, Any] = {}
            unique = sorted(set(row_orders))
            for start in range(0, len(unique), _CHUNK):
                part = unique[start : start + _CHUNK]
                marks = ",".join("?" * len(part))
                for order, blob in connection.execute(
                    f"SELECT row_order, value FROM final_col_{spec.sql} WHERE row_order IN ({marks})",
                    part,
                ):
                    found[order] = _from_bytes(spec.kind, self._decode_lazy(spec, blob))
            result[name] = [found.get(order) for order in row_orders]
        return result

    def scan_arrow(self, name: str, row_orders: Sequence[int], total_rows: int) -> pa.Array:
        """큰 칸 하나를 처음부터 끝까지 읽어 ``row_orders`` 순서의 Arrow 열로(json은 글)."""

        spec = self.by_name[name]
        values: list[Any] = [None] * total_rows
        for order, blob in self.connection().execute(
            f"SELECT row_order, value FROM final_col_{spec.sql} ORDER BY row_order"
        ):
            data = self._decode_lazy(spec, blob)
            values[order] = data if spec.kind == "bytes" else data.decode("utf-8")
        return pa.array([values[order] for order in row_orders], type=_ARROW_TYPE[spec.kind])

    def decode_row(self, values: dict[str, Any], skip: Iterable[str] = ()) -> dict[str, Any]:
        """Arrow에 글로 든 json 칸을 Python 값으로(``skip``은 이미 푼 칸)."""

        skipped = set(skip)
        for name in self.json_names:
            if name in skipped:
                continue
            value = values.get(name)
            if isinstance(value, str):
                values[name] = json.loads(value)
        return values

    def complete_rows(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Arrow 행(dict)에 큰 칸을 채우고 json 칸을 풀고 ``__row_order__``를 뺀다."""

        if not rows:
            return rows
        missing = [name for name in self.lazy_names if name not in rows[0]]
        if missing and ROW_ORDER in rows[0]:
            orders = [row[ROW_ORDER] for row in rows]
            fetched = self.fetch(missing, orders)
            for index, row in enumerate(rows):
                for name in missing:
                    row[name] = fetched[name][index]
        else:
            missing = []
        for row in rows:
            row.pop(ROW_ORDER, None)
            self.decode_row(row, skip=missing)
        return rows


def specs_from_metadata(metadata: Mapping[str, Any]) -> list[ColumnSpec] | None:
    payload = metadata.get("final_columns")
    if not isinstance(payload, list):
        return None
    return [ColumnSpec.from_dict(item) for item in payload]


def decode_inline_value(spec: ColumnSpec, value: Any) -> Any:
    return _decode_inline(spec.kind, value)


def decode_lazy_bytes(spec: ColumnSpec, data: bytes) -> Any:
    return _from_bytes(spec.kind, data)
