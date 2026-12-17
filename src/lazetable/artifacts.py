"""Artifact metadata, storage, and payload-lowering helpers."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol

import pyarrow as pa
import pyarrow.compute as pc

from .core import (
    PACK_OFFSET_KEY,
    PAYLOAD_COL_RE,
    ROW_VIEW_COL_RE,
    ArtifactId,
    LazyTable,
    PathResolution,
    ResolverContext,
    RootOverrides,
    SandboxRegistry,
    SandboxRoot,
    infer_resolver_context,
    make_artifact_ref,
    make_source_ref,
)


Scalar = str | int | float | bool | None
INTERNAL_SOURCE_ROW_IDX = "__lz_source_row_idx__"
LAZETABLE_STORAGE_FORMAT_VERSION = 1


class ArtifactKeyError(ValueError):
    """Base error for artifact unique-key validation failures."""


class MissingArtifactKeyFieldError(ArtifactKeyError):
    """Raised when a declared unique-key field is missing from an output row."""


class DuplicateArtifactKeyError(ArtifactKeyError):
    """Raised when output rows violate declared artifact uniqueness."""


class ArtifactPathFallbackWarning(UserWarning):
    """상대 위치에 artifact 디렉터리가 없어 저장된 절대 경로로 대체할 때 발생한다."""


class ColumnConflictError(ValueError):
    """조인이나 빌드에서 같은 이름의 열(논리 필드)이 두 곳에서 올 때 발생한다."""


class JoinKeyError(ValueError):
    """조인 키가 맞지 않을 때(부모 키 중복, ``how="strict"``에서 짝 없는 자식 행) 발생한다."""


JoinHow = Literal["strict", "inner", "left"]
JOIN_HOWS: tuple[str, ...] = ("strict", "inner", "left")


@dataclass(frozen=True)
class ArtifactJoin:
    """자식 행과 부모 행을 키로 잇는 규칙.

    - 부모의 조인 키 열은 붙이지 않는다(자식 키와 값이 같다). ``__``로 시작하는 부모 내부 열도 붙이지 않는다.
    - 나머지 부모 열(논리 필드 단위, payload·row view 메타 열 포함)은 ``rename``에 있으면 그 이름으로,
      없으면 ``prefix`` + 원래 이름으로 붙는다.
    - 붙는 이름이 이미 있는 열과 겹치면 ``ColumnConflictError``다(덮어쓰지 않는다).
    - ``how``: ``"strict"``(기본)는 모든 자식 행에 부모가 있어야 하고, ``"inner"``는 짝 없는 자식 행을 빼고,
      ``"left"``는 남기고 부모 열을 비운다. 부모 키가 중복이면 어느 경우든 ``JoinKeyError``다.
    """

    child_on: tuple[str, ...]
    parent_on: tuple[str, ...]
    prefix: str = ""
    rename: Mapping[str, str] = field(default_factory=dict)
    how: JoinHow = "strict"

    def __post_init__(self) -> None:
        object.__setattr__(self, "child_on", tuple(str(name) for name in self.child_on))
        object.__setattr__(self, "parent_on", tuple(str(name) for name in self.parent_on))
        object.__setattr__(self, "rename", {str(k): str(v) for k, v in dict(self.rename).items()})
        if not self.child_on or len(self.child_on) != len(self.parent_on):
            raise ValueError("child_on and parent_on must be non-empty and have the same length")
        if self.how not in JOIN_HOWS:
            raise ValueError(f"join how must be one of {JOIN_HOWS}: {self.how!r}")
        keys = set(self.parent_on) & set(self.rename)
        if keys:
            raise ValueError(f"parent join keys are not carried and cannot be renamed: {sorted(keys)}")

    def as_meta(self) -> dict[str, Any]:
        return {
            "child_on": list(self.child_on),
            "parent_on": list(self.parent_on),
            "prefix": self.prefix,
            "rename": dict(sorted(self.rename.items())),
            "how": self.how,
        }

    @classmethod
    def from_meta(cls, meta: Mapping[str, Any]) -> "ArtifactJoin":
        return cls(
            child_on=tuple(meta.get("child_on", [])),
            parent_on=tuple(meta.get("parent_on", [])),
            prefix=str(meta.get("prefix", "")),
            rename=dict(meta.get("rename") or {}),
            how=str(meta.get("how", "strict")),  # type: ignore[arg-type]
        )


@dataclass(frozen=True)
class ArtifactDependency:
    artifact_name: str
    artifact_version: str = "latest"
    join: ArtifactJoin | None = None


@dataclass
class Payload:
    payload_type: "PayloadType"
    data: Any
    metadata: dict[str, Any] | None = None


@dataclass
class PackedPayload:
    """행마다 파일을 만들지 않고 artifact의 묶음 파일(``payload/packs/pack-NNNNNN.bin``)에 이어 붙이는 payload.

    작은 payload가 수십만 개일 때 파일 수를 줄인다. 행에는 묶음 파일 ref, 시작 위치(``pack_offset``), 길이
    (``size_bytes``), 그 구간의 sha256이 남는다. 같은 artifact 안에서 바이트가 같으면(sha256) 한 번만 쓴다.
    """

    payload_type: "PayloadType"
    data: Any
    metadata: dict[str, Any] | None = None


@dataclass
class ExternalPayloadRef:
    """Lazy field declaration for an already-existing external payload.

    다른 artifact의 묶음 payload를 가리킬 때는 ``metadata``에 ``pack_offset``, ``size_bytes``(와 ``sha256``)를 넣는다.
    """

    payload_type: "PayloadType"
    ref: str
    metadata: dict[str, Any] | None = None


@dataclass
class SourcePayloadRef:
    """Lazy field declaration backed by a registered sandbox root."""

    payload_type: "PayloadType"
    sandbox_root: SandboxRoot
    relative_path: str
    metadata: dict[str, Any] | None = None


class PayloadType(Protocol):
    payload_id: str
    default_extension: str

    def dump_to_path(
        self,
        data: Any,
        path: Path,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Scalar]: ...

    def load_from_path(
        self,
        path: Path,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> Any: ...

    def payload(self, data: Any, **kwargs: Any) -> Payload: ...

    def external_ref(self, ref: str, **kwargs: Any) -> ExternalPayloadRef: ...

    def source_path(
        self, sandbox_root: SandboxRoot, relative_path: str, **kwargs: Any
    ) -> SourcePayloadRef: ...


class PayloadTypeBase:
    """Shared convenience base class for PayloadType implementations."""

    payload_id: str
    default_extension: str

    def payload(self, data: Any, **kwargs: Any) -> Payload:
        return Payload(self, data, metadata=kwargs or None)

    def packed(self, data: Any, **kwargs: Any) -> PackedPayload:
        """묶음 파일에 이어 붙일 payload. 빠르게 쓰려면 ``dump_to_bytes``·``load_from_bytes``를 구현한다."""

        return PackedPayload(self, data, metadata=kwargs or None)

    def external_ref(self, ref: str, **kwargs: Any) -> ExternalPayloadRef:
        return ExternalPayloadRef(self, ref=ref, metadata=kwargs or None)

    def source_path(
        self, sandbox_root: SandboxRoot, relative_path: str, **kwargs: Any
    ) -> SourcePayloadRef:
        return SourcePayloadRef(
            self,
            sandbox_root=sandbox_root,
            relative_path=relative_path,
            metadata=kwargs or None,
        )


def dump_payload_bytes(
    payload_type: Any, data: Any, *, metadata: dict[str, Any]
) -> tuple[bytes, dict[str, Scalar]]:
    """payload를 바이트로 만든다. ``dump_to_bytes``가 없으면 임시 파일로 ``dump_to_path``를 부른다."""

    dumper = getattr(payload_type, "dump_to_bytes", None)
    if dumper is not None:
        data_bytes, extra = dumper(data, metadata=metadata)
        return bytes(data_bytes), dict(extra or {})
    import tempfile

    suffix = "." + str(payload_type.default_extension).lstrip(".")
    handle, name = tempfile.mkstemp(suffix=suffix)
    os.close(handle)
    try:
        extra = payload_type.dump_to_path(data, Path(name), metadata=metadata)
        return Path(name).read_bytes(), dict(extra or {})
    finally:
        try:
            os.unlink(name)
        except OSError:
            pass


PACK_DIR = "packs"
DEFAULT_PACK_MAX_BYTES = 2 * 1024**3


@dataclass(frozen=True, slots=True)
class PackedSlot:
    """묶음 파일 안 한 구간. ``relative_path``는 artifact 디렉터리 기준(``payload/packs/…``)."""

    relative_path: str
    offset: int
    size_bytes: int
    sha256: str


class PackWriter:
    """artifact의 묶음 파일에 바이트를 이어 붙인다(스레드 안전).

    - 프로세스마다 새 묶음 파일부터 쓴다(재개 때 이전 파일 끝에 붙이지 않는다). 앞 실행이 쓰다 만 바이트는
      참조되지 않을 뿐 기존 구간을 망가뜨리지 않는다.
    - ``dedup``이면 같은 sha256은 이미 쓴 구간을 돌려준다. 재개 때는 ``seed``로 커밋된 구간을 다시 알려 준다.
    - 한 파일이 ``max_bytes``를 넘으면 다음 파일로 넘어간다(payload 하나가 더 크면 그 파일에 혼자 담긴다).
    """

    def __init__(self, artifact_dir: Path, *, max_bytes: int = DEFAULT_PACK_MAX_BYTES, dedup: bool = True):
        if max_bytes <= 0:
            raise ValueError("pack max_bytes must be positive")
        import threading

        self.artifact_dir = Path(artifact_dir)
        self.max_bytes = int(max_bytes)
        self.dedup = dedup
        self._lock = threading.Lock()
        self._index: dict[str, PackedSlot] = {}
        self._handle: Any = None
        self._relative: str | None = None
        self._size = 0
        self._next_number: int | None = None

    @property
    def pack_dir(self) -> Path:
        return self.artifact_dir / "payload" / PACK_DIR

    def seed(self, slots: Any) -> None:
        with self._lock:
            for slot in slots:
                self._index.setdefault(slot.sha256, slot)

    def _open_next(self) -> None:
        self._close_current()
        self.pack_dir.mkdir(parents=True, exist_ok=True)
        if self._next_number is None:
            numbers = [
                int(path.stem.split("-", 1)[1])
                for path in self.pack_dir.glob("pack-*.bin")
                if path.stem.split("-", 1)[1].isdigit()
            ]
            self._next_number = max(numbers, default=0) + 1
        name = f"pack-{self._next_number:06d}.bin"
        self._next_number += 1
        self._handle = (self.pack_dir / name).open("ab")
        self._handle.seek(0, os.SEEK_END)
        self._size = self._handle.tell()
        self._relative = f"payload/{PACK_DIR}/{name}"

    def _close_current(self) -> None:
        if self._handle is not None:
            self._handle.flush()
            os.fsync(self._handle.fileno())
            self._handle.close()
            self._handle = None

    def append(self, data: bytes) -> PackedSlot:
        sha = hashlib.sha256(data).hexdigest()
        with self._lock:
            if self.dedup and sha in self._index:
                return self._index[sha]
            if self._handle is None or (self._size > 0 and self._size + len(data) > self.max_bytes):
                self._open_next()
            offset = self._size
            self._handle.write(data)
            self._handle.flush()
            self._size += len(data)
            assert self._relative is not None
            slot = PackedSlot(self._relative, offset, len(data), sha)
            if self.dedup:
                self._index[sha] = slot
            return slot

    def close(self) -> None:
        with self._lock:
            self._close_current()


@dataclass(frozen=True)
class ArtifactStorePaths:
    """Store 루트와 이 store로 여는 artifact의 기본 경로 해석 규칙."""

    artifact_roots: dict[str, Path]
    path_resolution: PathResolution = "relative"
    root_overrides: RootOverrides | None = None


def _normalize_root_overrides(overrides: RootOverrides | None, base: Path) -> dict[str, str]:
    """상대 경로 override를 ``base`` 기준으로 결합해 절대 경로 문자열로 만든다."""

    normalized: dict[str, str] = {}
    for key, value in (overrides or {}).items():
        path = Path(value)
        if not path.is_absolute():
            path = (base / path).resolve()
        normalized[str(key)] = str(path)
    return normalized


class ArtifactStore:
    def __init__(self, paths: ArtifactStorePaths):
        self.paths = paths

    def artifact_dir(self, root_name: str, artifact_name: str, artifact_version: str) -> Path:
        return self.paths.artifact_roots[root_name] / artifact_name / artifact_version

    def artifact_root_map(self) -> dict[str, str]:
        return {name: str(path) for name, path in self.paths.artifact_roots.items()}

    def merged_root_overrides(
        self, root_overrides: RootOverrides | None = None, *, base: Path | None = None
    ) -> dict[str, str]:
        """Store 기본 override와 호출 override를 합친다.

        호출 쪽이 키 단위로 우선한다. 상대 경로 값은 ``base``(생략 시 ``default`` 루트) 기준이다.
        """

        merged = {**(self.paths.root_overrides or {}), **(root_overrides or {})}
        if base is None:
            base = Path(self.paths.artifact_roots.get("default", Path.cwd()))
        return _normalize_root_overrides(merged, base)

    def open(
        self,
        artifact_name: str,
        artifact_version: str = "latest",
        *,
        root_name: str = "default",
        join_parents: bool = False,
        sandbox_registry: SandboxRegistry | None = None,
        path_resolution: PathResolution | None = None,
        root_overrides: RootOverrides | None = None,
    ) -> LazyTable:
        root = Path(self.paths.artifact_roots[root_name])
        overrides = self.merged_root_overrides(root_overrides, base=root)
        if artifact_version == "latest":
            base = root / artifact_name
            candidates = (
                [path for path in base.iterdir() if path.is_dir() and not path.name.startswith(".")]
                if base.exists()
                else []
            )
            if not candidates:
                raise FileNotFoundError(f"artifact not found: {artifact_name}@latest")
            artifact_dir = max(candidates, key=lambda path: path.stat().st_mtime)
            artifact_version = artifact_dir.name
        else:
            artifact_dir = root / artifact_name / artifact_version
        artifact_dir = Path(overrides.get(f"{artifact_name}@{artifact_version}", artifact_dir))
        return open_artifact(
            artifact_dir,
            store=self,
            join_parents=join_parents,
            sandbox_registry=sandbox_registry,
            path_resolution=path_resolution or self.paths.path_resolution,
            root_overrides=overrides,
        )


def open_artifact(
    path: str | Path,
    *,
    store: ArtifactStore | None = None,
    join_parents: bool = False,
    sandbox_registry: SandboxRegistry | None = None,
    path_resolution: PathResolution | None = None,
    root_overrides: RootOverrides | None = None,
    prefetch: bool = False,
) -> LazyTable:
    """완성 SQLite artifact를 연다.

    큰 칸(lazy)은 Arrow 표에 넣지 않고 행을 꺼낼 때 읽는다. ``prefetch=True``면 열 때 모두 읽는다.

    ``path_resolution="relative"``(store가 없을 때의 기본값)는 payload ref를 실제로 연
    artifact 디렉터리와 그 저장 루트 기준으로 해석하고, ``"absolute"``는 artifact에
    저장된 ``artifact_roots``를 그대로 쓴다. ``root_overrides``(``"<name>@<version>"`` 또는
    ``"default"`` → 경로)는 두 모드 모두에서 최우선이며, 상대 경로 값은 store 루트(store가
    없으면 이 artifact의 저장 루트) 기준으로 결합한다. ``join_parents``로 여는 부모에도 같은
    규칙을 전달한다.
    """

    artifact_dir = Path(path)
    resolution: PathResolution = path_resolution or (
        store.paths.path_resolution if store is not None else "relative"
    )
    storage_root = artifact_dir.parent.parent
    overrides = (
        store.merged_root_overrides(
            root_overrides, base=Path(store.paths.artifact_roots.get("default", storage_root))
        )
        if store is not None
        else _normalize_root_overrides(root_overrides, storage_root)
    )
    sqlite_path = artifact_dir / "artifact.sqlite"
    if sqlite_path.is_file():
        from .sqlite_store import SQLiteArtifactStore

        sqlite_store = SQLiteArtifactStore(sqlite_path)
        schema_version = sqlite_store.validate_schema(read_only=True)
        stored = sqlite_store.artifact(read_only=True)
        if stored is None or stored.status != "completed":
            raise ValueError(f"artifact is not completed: {artifact_dir}")
        final_columns = sqlite_store.final_columns()
        manifest = final_columns.read_inline_table(with_row_order=bool(final_columns.lazy_names))
        meta = {
            **stored.metadata,
            "artifact_name": stored.artifact_name,
            "artifact_version": stored.artifact_version,
            "storage_format": "sqlite",
            "storage_format_version": schema_version,
            "row_count": stored.output_row_count,
            "content_hash": stored.content_hash,
            "dependencies": sqlite_store.dependencies(),
            "statistics": sqlite_store.statistics(),
        }
        artifact_id = ArtifactId(stored.artifact_name, stored.artifact_version)
        table = _table_from_artifact_parts(
            table=manifest,
            artifact_id=artifact_id,
            path=artifact_dir,
            meta=meta,
            sandbox_registry=sandbox_registry,
            path_resolution=resolution,
            root_overrides=overrides,
            final_columns=final_columns,
        )
        if prefetch:
            table = table.load_columns()
        if not join_parents:
            return table
        return join_parent_tables(
            table,
            store=store,
            sandbox_registry=sandbox_registry,
            path_resolution=resolution,
            root_overrides=overrides,
        )
    raise FileNotFoundError(f"SQLite artifact not found: {sqlite_path}")


@dataclass
class ArtifactWriteResult:
    table: LazyTable
    lowered_rows: list[dict[str, Any]]


@dataclass
class ArtifactWriter:
    artifact_name: str
    artifact_version: str
    out_dir: Path
    artifact_roots: dict[str, str] = field(default_factory=dict)
    unique_key_fields: tuple[str, ...] = ()
    pack_max_bytes: int = DEFAULT_PACK_MAX_BYTES
    pack_dedup: bool = True

    def __post_init__(self) -> None:
        self.payload_dir.mkdir(parents=True, exist_ok=True)
        self.packer = PackWriter(self.out_dir, max_bytes=self.pack_max_bytes, dedup=self.pack_dedup)

    def close(self) -> None:
        """열린 묶음 파일을 디스크에 내리고 닫는다."""

        self.packer.close()

    @property
    def artifact_id(self) -> ArtifactId:
        return ArtifactId(self.artifact_name, self.artifact_version)

    @property
    def payload_dir(self) -> Path:
        return self.out_dir / "payload"

    def write_payload_rows(
        self,
        rows: list[dict[str, Any]],
        *,
        row_written_callback: Any | None = None,
    ) -> list[dict[str, Any]]:
        lowered_rows: list[dict[str, Any]] = []
        seen_keys: set[tuple[Any, ...]] = set()
        for row_idx, row in enumerate(rows):
            if self.unique_key_fields:
                key = self._extract_unique_key(row)
                if key in seen_keys:
                    raise DuplicateArtifactKeyError(
                        "duplicate artifact unique key detected: "
                        f"fields={self.unique_key_fields}, value={key}"
                    )
                seen_keys.add(key)
            lowered_row, source_row_idx = self._lower_row(row, row_idx=row_idx)
            lowered_rows.append(lowered_row)
            if row_written_callback is not None and source_row_idx is not None:
                row_written_callback(int(source_row_idx))
        return lowered_rows

    def _extract_unique_key(self, row: dict[str, Any]) -> tuple[Any, ...]:
        values: list[Any] = []
        for field_name in self.unique_key_fields:
            if field_name not in row:
                raise MissingArtifactKeyFieldError(
                    "artifact unique key field missing from output row: "
                    f"{field_name!r} (declared key={self.unique_key_fields})"
                )
            values.append(row[field_name])
        return tuple(values)

    def extract_unique_key(self, row: dict[str, Any]) -> tuple[Any, ...]:
        return self._extract_unique_key(row)

    def lower_row(self, row: dict[str, Any], *, row_idx: int) -> dict[str, Any]:
        lowered, _ = self._lower_row(row, row_idx=row_idx)
        return lowered

    def _lower_row(self, row: dict[str, Any], *, row_idx: int) -> tuple[dict[str, Any], int | None]:
        row_id = make_row_id(row, row_idx=row_idx, unique_key_fields=self.unique_key_fields)
        lowered: dict[str, Any] = {}
        source_row_idx = row.get(INTERNAL_SOURCE_ROW_IDX)
        for key, value in row.items():
            if key == INTERNAL_SOURCE_ROW_IDX:
                continue
            if isinstance(value, Payload):
                lowered.update(self._lower_payload_field(key, value, row_id=row_id))
            elif isinstance(value, PackedPayload):
                lowered.update(self._lower_packed_field(key, value))
            elif isinstance(value, ExternalPayloadRef):
                lowered.update(self._lower_external_payload_field(key, value))
            elif isinstance(value, SourcePayloadRef):
                lowered.update(self._lower_source_payload_field(key, value))
            else:
                lowered[key] = value
        return lowered, int(source_row_idx) if source_row_idx is not None else None

    def _lower_payload_field(
        self, field_name: str, payload: Payload, *, row_id: str
    ) -> dict[str, Any]:
        payload_type = payload.payload_type
        filename = f"{field_name}.{payload_type.default_extension.lstrip('.')}"
        path = self.payload_dir / row_id / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.stem}.tmp-{uuid.uuid4().hex}{path.suffix}")
        try:
            extra_meta = payload_type.dump_to_path(
                payload.data,
                temporary,
                metadata=dict(payload.metadata or {}),
            )
            os.replace(temporary, path)
        finally:
            if temporary.exists():
                temporary.unlink()
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        relative_path = f"{row_id}/{filename}"
        payload_ref = make_artifact_ref(
            artifact_id=self.artifact_id.text,
            relative_path=f"payload/{relative_path}",
        )
        lowered = {
            f"[payload_id]{field_name}": str(payload_type.payload_id),
            f"[payload_ref]{field_name}": payload_ref,
            f"[payload_status]{field_name}": "present",
            f"[payload_sha256]{field_name}": digest.hexdigest(),
            f"[payload_size_bytes]{field_name}": path.stat().st_size,
        }
        for meta_key, meta_value in extra_meta.items():
            lowered[f"[payload_{meta_key}]{field_name}"] = meta_value
        return lowered

    def _lower_packed_field(self, field_name: str, payload: PackedPayload) -> dict[str, Any]:
        data, extra_meta = dump_payload_bytes(
            payload.payload_type, payload.data, metadata=dict(payload.metadata or {})
        )
        slot = self.packer.append(data)
        lowered: dict[str, Any] = {
            f"[payload_id]{field_name}": str(payload.payload_type.payload_id),
            f"[payload_ref]{field_name}": make_artifact_ref(
                artifact_id=self.artifact_id.text, relative_path=slot.relative_path
            ),
            f"[payload_status]{field_name}": "present",
            f"[payload_sha256]{field_name}": slot.sha256,
            f"[payload_size_bytes]{field_name}": slot.size_bytes,
            f"[payload_{PACK_OFFSET_KEY}]{field_name}": slot.offset,
        }
        for meta_key, meta_value in extra_meta.items():
            lowered[f"[payload_{meta_key}]{field_name}"] = meta_value
        return lowered

    def _lower_external_payload_field(
        self, field_name: str, payload: ExternalPayloadRef
    ) -> dict[str, Any]:
        lowered = {
            f"[payload_id]{field_name}": str(payload.payload_type.payload_id),
            f"[payload_ref]{field_name}": str(payload.ref),
            f"[payload_status]{field_name}": "present",
        }
        for meta_key, meta_value in dict(payload.metadata or {}).items():
            lowered[f"[payload_{meta_key}]{field_name}"] = meta_value
        return lowered

    def _lower_source_payload_field(
        self, field_name: str, payload: SourcePayloadRef
    ) -> dict[str, Any]:
        lowered = {
            f"[payload_id]{field_name}": str(payload.payload_type.payload_id),
            f"[payload_ref]{field_name}": make_source_ref(
                sandbox_name=payload.sandbox_root.name,
                relative_path=payload.relative_path,
            ),
            f"[payload_status]{field_name}": "present",
        }
        for meta_key, meta_value in dict(payload.metadata or {}).items():
            lowered[f"[payload_{meta_key}]{field_name}"] = meta_value
        return lowered


def make_row_id(
    row: dict[str, Any],
    *,
    row_idx: int,
    unique_key_fields: tuple[str, ...] = (),
) -> str:
    if unique_key_fields:
        parts: list[str] = []
        for field_name in unique_key_fields:
            if field_name not in row:
                raise MissingArtifactKeyFieldError(
                    "cannot build row_id because unique-key field is missing: "
                    f"{field_name!r} (declared key={unique_key_fields})"
                )
            parts.append(f"{field_name}={_safe_row_token(str(row[field_name]))}")
        return "__".join(parts)

    key_candidates = ("tooth_uid", "arch_uid", "case_uid", "id")
    for key in key_candidates:
        value = row.get(key)
        if value is not None:
            return f"{key}={_safe_row_token(str(value))}"
    payload = json.dumps(row_idx, ensure_ascii=False)
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]
    return f"row_{row_idx:06d}_{digest}"


def _safe_row_token(value: str) -> str:
    return value.replace("\\", "_").replace("/", "_").replace(":", "__").replace(" ", "_")


def write_artifact(
    *,
    artifact_name: str,
    artifact_version: str,
    rows: list[dict[str, Any]],
    out_dir: Path,
    table_meta: dict[str, Any] | None = None,
    meta: dict[str, Any] | None = None,
    artifact_roots: dict[str, str] | None = None,
    row_written_callback: Any | None = None,
    unique_key_fields: tuple[str, ...] = (),
) -> ArtifactWriteResult:
    effective_roots = dict(artifact_roots or {})
    effective_roots.setdefault(f"{artifact_name}@{artifact_version}", str(out_dir))

    writer = ArtifactWriter(
        artifact_name=artifact_name,
        artifact_version=artifact_version,
        out_dir=out_dir,
        artifact_roots=effective_roots,
        unique_key_fields=tuple(unique_key_fields),
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        lowered_rows = writer.write_payload_rows(rows, row_written_callback=row_written_callback)
    finally:
        writer.close()
    return write_lowered_artifact(
        artifact_name=artifact_name,
        artifact_version=artifact_version,
        lowered_rows=lowered_rows,
        out_dir=out_dir,
        table_meta=table_meta,
        meta=meta,
        artifact_roots=effective_roots,
        unique_key_fields=unique_key_fields,
    )


def write_lowered_artifact(
    *,
    artifact_name: str,
    artifact_version: str,
    lowered_rows: list[dict[str, Any]],
    out_dir: Path,
    table_meta: dict[str, Any] | None = None,
    meta: dict[str, Any] | None = None,
    artifact_roots: dict[str, str] | None = None,
    unique_key_fields: tuple[str, ...] = (),
) -> ArtifactWriteResult:
    """이미 payload가 저장된 lowered row를 완성 SQLite artifact로 기록한다."""

    from .sqlite_store import SQLiteArtifactStore

    effective_roots = dict(artifact_roots or {})
    effective_roots.setdefault(f"{artifact_name}@{artifact_version}", str(out_dir))
    normalized_rows = [_normalize_metadata_dict(row) for row in lowered_rows]
    final_meta = {
        "artifact_name": artifact_name,
        "artifact_version": artifact_version,
        "storage_format_version": LAZETABLE_STORAGE_FORMAT_VERSION,
        "row_count": len(normalized_rows),
        "artifact_roots": effective_roots,
    }
    if table_meta:
        final_meta.update(_normalize_metadata_dict(table_meta))
    if meta:
        final_meta.update(_normalize_metadata_dict(meta))
    signature_payload = {
        "artifact_name": artifact_name,
        "artifact_version": artifact_version,
        "rows": normalized_rows,
    }
    build_signature = hashlib.sha256(
        json.dumps(signature_payload, ensure_ascii=False, sort_keys=True).encode()
    ).hexdigest()
    store = SQLiteArtifactStore(out_dir / "artifact.sqlite")
    store.initialize_build(
        artifact_name=artifact_name,
        artifact_version=artifact_version,
        build_signature=build_signature,
        signature_payload=signature_payload,
        dependencies=list(final_meta.get("dependencies", [])),
    )
    store.ensure_source_rows(len(normalized_rows))
    final_rows: list[dict[str, Any]] = []
    for row_idx, row in enumerate(normalized_rows):
        key_values = [row[field] for field in unique_key_fields] if unique_key_fields else [row_idx]
        unique_key = json.dumps(key_values, ensure_ascii=False, sort_keys=True)
        payload_records = payload_records_from_lowered(row)
        store.commit_source(row_idx, [(0, unique_key, row, payload_records)])
        final_rows.append({**row, "__unique_key__": key_values})
    content_hash = hashlib.sha256(
        json.dumps(final_rows, ensure_ascii=False, sort_keys=True).encode()
    ).hexdigest()
    store.finalize(
        rows=final_rows,
        metadata=final_meta,
        statistics={},
        content_hash=content_hash,
    )
    store.checkpoint_and_close()
    return ArtifactWriteResult(
        table=open_artifact(out_dir),
        lowered_rows=lowered_rows,
    )


def payload_records_from_lowered(row: Mapping[str, Any]) -> list[Any]:
    """lowered row의 ``[payload_*]`` 열에서 SQLite payload 기록을 만든다.

    이 artifact 안 payload(``art://…/payload/…``)는 artifact 디렉터리 기준 경로로, 묶음 payload는 시작 위치도 함께 둔다.
    """

    from .sqlite_store import PayloadRecord

    records: list[PayloadRecord] = []
    for key, reference in row.items():
        if not key.startswith("[payload_ref]") or reference is None:
            continue
        field_name = key[len("[payload_ref]") :]
        raw_reference = str(reference)
        marker = "/payload/"
        relative_path = (
            f"payload/{raw_reference.split(marker, 1)[1]}"
            if raw_reference.startswith("art://") and marker in raw_reference
            else raw_reference
        )
        offset = row.get(f"[payload_{PACK_OFFSET_KEY}]{field_name}")
        records.append(
            PayloadRecord(
                field_name=field_name,
                payload_id=str(row.get(f"[payload_id]{field_name}") or ""),
                relative_path=relative_path,
                status=str(row.get(f"[payload_status]{field_name}") or "present"),
                size_bytes=int(row.get(f"[payload_size_bytes]{field_name}") or 0),
                sha256=str(row.get(f"[payload_sha256]{field_name}") or ""),
                byte_offset=None if offset is None else int(offset),
            )
        )
    return records


def _normalize_metadata_value(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): _normalize_metadata_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_normalize_metadata_value(v) for v in value]
    if isinstance(value, tuple):
        return [_normalize_metadata_value(v) for v in value]
    return value


def _normalize_metadata_dict(payload: dict[str, Any]) -> dict[str, Any]:
    return {str(key): _normalize_metadata_value(value) for key, value in payload.items()}


def serialize_dependencies(dependencies: list[ArtifactDependency]) -> list[dict[str, Any]]:
    payload: list[dict[str, Any]] = []
    for dep in dependencies:
        item: dict[str, Any] = {
            "artifact_name": dep.artifact_name,
            "artifact_version": dep.artifact_version,
        }
        if dep.join is not None:
            item["join"] = dep.join.as_meta()
        payload.append(item)
    return payload


def _dependency_from_meta(meta: dict[str, Any]) -> ArtifactDependency:
    join_meta = meta.get("join")
    join = ArtifactJoin.from_meta(join_meta) if isinstance(join_meta, dict) else None
    return ArtifactDependency(
        artifact_name=str(meta["artifact_name"]),
        artifact_version=str(meta.get("artifact_version", "latest")),
        join=join,
    )


def join_parent_tables(
    table: LazyTable,
    *,
    store: ArtifactStore | None = None,
    sandbox_registry: SandboxRegistry | None = None,
    path_resolution: PathResolution | None = None,
    root_overrides: RootOverrides | None = None,
) -> LazyTable:
    """부모 artifact를 열어 child-wins 규칙으로 join한다.

    ``path_resolution``과 ``root_overrides``를 생략하면 ``table``을 열 때 쓴 규칙을 따른다.
    """

    dependency_payload = table.meta.get("dependencies")
    if not isinstance(dependency_payload, list) or not dependency_payload:
        return table

    context = table.resolver_context
    resolution: PathResolution = path_resolution or context.path_resolution
    storage_root = table.path.parent.parent if table.path is not None else Path.cwd()
    if store is not None:
        added = store.merged_root_overrides(
            root_overrides, base=Path(store.paths.artifact_roots.get("default", storage_root))
        )
    else:
        added = _normalize_root_overrides(root_overrides, storage_root)
    overrides = {**context.root_overrides, **added}

    current = table
    for dependency_meta in dependency_payload:
        if not isinstance(dependency_meta, dict):
            continue
        dependency = _dependency_from_meta(dependency_meta)
        parent = _open_dependency_artifact(
            dependency,
            table=table,
            store=store,
            sandbox_registry=sandbox_registry,
            path_resolution=resolution,
            root_overrides=overrides,
        )
        current = _join_parent_child(
            parent=parent, child=current, dependency=dependency, sandbox_registry=sandbox_registry
        )
    return current


def _open_dependency_artifact(
    dependency: ArtifactDependency,
    *,
    table: LazyTable,
    store: ArtifactStore | None,
    sandbox_registry: SandboxRegistry | None,
    path_resolution: PathResolution = "absolute",
    root_overrides: Mapping[str, str] | None = None,
) -> LazyTable:
    overrides = dict(root_overrides or {})
    options: dict[str, Any] = {
        "join_parents": True,
        "sandbox_registry": sandbox_registry,
        "path_resolution": path_resolution,
        "root_overrides": overrides,
    }
    namespace = f"{dependency.artifact_name}@{dependency.artifact_version}"
    if namespace in overrides:
        return open_artifact(overrides[namespace], store=store, **options)
    if store is not None:
        return store.open(dependency.artifact_name, dependency.artifact_version, **options)
    if path_resolution == "relative" and table.path is not None:
        storage_root = Path(overrides.get("default", table.path.parent.parent))
        candidate = storage_root / dependency.artifact_name / dependency.artifact_version
        if candidate.is_dir():
            return open_artifact(candidate, **options)
        warnings.warn(
            f"부모 artifact {namespace}가 상대 위치 {candidate}에 없어 저장된 artifact_roots로 대체합니다",
            ArtifactPathFallbackWarning,
            stacklevel=2,
        )

    artifact_roots = table.meta.get("artifact_roots", {})
    if not isinstance(artifact_roots, dict):
        raise FileNotFoundError(
            "artifact_roots metadata missing; cannot resolve dependency without store"
        )
    default_root = artifact_roots.get("default")
    if not default_root:
        raise FileNotFoundError(
            "default artifact root missing; cannot resolve dependency without store"
        )
    path = Path(str(default_root)) / dependency.artifact_name / dependency.artifact_version
    return open_artifact(path, **options)


def _join_parent_child(
    *,
    parent: LazyTable,
    child: LazyTable,
    dependency: ArtifactDependency,
    sandbox_registry: SandboxRegistry | None,
) -> LazyTable:
    if dependency.join is None:
        raise ValueError(
            f"dependency join is required for auto-join: {dependency.artifact_name}@{dependency.artifact_version}"
        )

    parent = parent.load_columns()
    try:
        joined_manifest = join_arrow_tables(child.table, parent.table, dependency.join)
    except (ColumnConflictError, JoinKeyError) as error:
        raise type(error)(
            f"{dependency.artifact_name}@{dependency.artifact_version} 부모 조인: {error}"
        ) from error
    child_context = child.resolver_context
    joined_roots = {
        **parent.resolver_context.artifact_roots,
        **child_context.artifact_roots,
    }
    joined_meta = child.meta
    joined_meta["artifact_roots"] = joined_roots
    # 부모와 자식의 root는 각자 열 때 이미 해석되었으므로 다시 추론하지 않는다.
    return LazyTable.from_table(
        joined_manifest,
        artifact_id=child.artifact_id,
        path=child.path,
        meta=joined_meta,
        resolver_context=ResolverContext(
            sandbox_registry or child_context.sandbox_registry,
            joined_roots,
            child_context.path_resolution,
            child_context.root_overrides,
        ),
        context=child.context,
        final_columns=_merged_final_columns(child, parent, dependency.join),
    )


def _merged_final_columns(child: LazyTable, parent: LazyTable, join: ArtifactJoin) -> Any:
    """자식의 큰 칸 정보에 부모 json 칸(붙은 이름)을 더한다."""

    parent_columns = parent.final_columns
    if parent_columns is None or not parent_columns.json_names:
        return child.final_columns
    mapping = joined_parent_fields(parent.table.column_names, join)
    renamed = {mapping[name] for name in parent_columns.json_names if name in mapping}
    from .columnar import FinalColumns

    base = child.final_columns
    if base is None:
        return FinalColumns.json_only(renamed)
    return base.with_extra_json(renamed)


def logical_field(column: str) -> str:
    """물리 열 이름의 논리 필드 이름. ``[payload_ref]mesh``·``[row_view_id]mesh`` → ``mesh``."""

    match = PAYLOAD_COL_RE.match(column) or ROW_VIEW_COL_RE.match(column)
    return column if match is None else match.group("field")


def is_internal_field(name: str) -> bool:
    """lazetable 내부 열(``__``로 시작). 조인으로 부모에서 넘어가지 않는다."""

    return name.startswith("__")


def _renamed_column(column: str, new_field: str) -> str:
    match = PAYLOAD_COL_RE.match(column)
    if match is not None:
        return f"[payload_{match.group('meta')}]{new_field}"
    match = ROW_VIEW_COL_RE.match(column)
    if match is not None:
        return f"[row_view_{match.group('meta')}]{new_field}"
    return new_field


def joined_parent_fields(parent_columns: list[str], join: ArtifactJoin) -> dict[str, str]:
    """부모에서 붙을 논리 필드(원래 이름 → 붙는 이름). 키·내부 열은 빠진다.

    ``rename``에 부모에 없는 필드가 있거나, 붙는 이름끼리 겹치면 오류다.
    """

    fields = []
    for column in parent_columns:
        name = logical_field(column)
        if name not in fields:
            fields.append(name)
    carried = [name for name in fields if name not in join.parent_on and not is_internal_field(name)]
    unknown = sorted(set(join.rename) - set(carried))
    if unknown:
        raise ColumnConflictError(f"rename에 부모에 없는(또는 키·내부) 필드가 있음: {unknown}")
    mapping = {name: join.rename.get(name, f"{join.prefix}{name}") for name in carried}
    seen: dict[str, str] = {}
    for original, new in mapping.items():
        if is_internal_field(new):
            raise ColumnConflictError(f"부모 필드 {original!r}를 내부 이름 {new!r}로 바꿀 수 없음")
        if new in seen:
            raise ColumnConflictError(
                f"부모 필드 {seen[new]!r}와 {original!r}가 같은 이름 {new!r}로 붙음"
            )
        seen[new] = original
    return mapping


def check_field_conflicts(existing: set[str], added: Mapping[str, str], *, where: str) -> None:
    """``added``(원래 → 붙는 이름)의 붙는 이름이 ``existing`` 논리 필드와 겹치면 오류."""

    conflicts = sorted(new for new in added.values() if new in existing)
    if conflicts:
        hints = ", ".join(f"{added_name}" for added_name in conflicts)
        raise ColumnConflictError(
            f"{where}: 같은 이름의 열이 이미 있음: {hints}. ArtifactJoin의 prefix나 rename으로 이름을 바꿀 것"
        )


def join_arrow_tables(child: pa.Table, parent: pa.Table, join: ArtifactJoin) -> pa.Table:
    """자식(왼쪽) 행 순서를 지키며 부모 열을 붙인다. 규칙은 ``ArtifactJoin`` 참고."""

    for name in join.child_on:
        if name not in child.column_names:
            raise JoinKeyError(f"자식에 조인 키 열이 없음: {name!r}")
    for name in join.parent_on:
        if name not in parent.column_names:
            raise JoinKeyError(f"부모에 조인 키 열이 없음: {name!r}")
    mapping = joined_parent_fields(parent.column_names, join)
    child_fields = {logical_field(column) for column in child.column_names}
    check_field_conflicts(child_fields, mapping, where="조인")

    parent_keys = list(zip(*(parent[name].to_pylist() for name in join.parent_on), strict=True))
    index: dict[tuple[Any, ...], int] = {}
    duplicates: list[tuple[Any, ...]] = []
    for position, key in enumerate(parent_keys):
        if key in index:
            duplicates.append(key)
        else:
            index[key] = position
    if duplicates:
        raise JoinKeyError(
            f"부모 키가 중복됨({len(duplicates)}개, 예: {duplicates[:3]}): {list(join.parent_on)}"
        )

    child_keys = list(zip(*(child[name].to_pylist() for name in join.child_on), strict=True))
    child_indices: list[int] = []
    parent_indices: list[int | None] = []
    missing: list[tuple[Any, ...]] = []
    for position, key in enumerate(child_keys):
        found = index.get(key)
        if found is None:
            missing.append(key)
            if join.how == "inner":
                continue
            if join.how == "strict":
                continue
        child_indices.append(position)
        parent_indices.append(found)
    if missing and join.how == "strict":
        raise JoinKeyError(
            f"부모가 없는 자식 행 {len(missing)}개(예: {missing[:3]}). "
            "빼려면 how='inner', 남기려면 how='left'"
        )

    take_child = pa.array(child_indices, type=pa.int64())
    take_parent = pa.array(parent_indices, type=pa.int64())
    arrays: list[pa.Array | pa.ChunkedArray] = []
    names: list[str] = []
    for column in child.column_names:
        arrays.append(pc.take(child[column], take_child))
        names.append(column)
    for column in parent.column_names:
        field_name = logical_field(column)
        if field_name not in mapping:
            continue
        arrays.append(pc.take(parent[column], take_parent))
        names.append(_renamed_column(column, mapping[field_name]))
    out = pa.table(arrays, names=names)
    if child.schema.metadata:
        out = out.replace_schema_metadata(child.schema.metadata)
    return out


def _table_from_artifact_parts(
    *,
    table: pa.Table,
    artifact_id: ArtifactId,
    path: Path,
    meta: dict[str, Any],
    sandbox_registry: SandboxRegistry | None,
    path_resolution: PathResolution = "relative",
    root_overrides: Mapping[str, str] | None = None,
    final_columns: Any = None,
) -> LazyTable:
    merged_context = {
        "artifact_root": str(path.parent.parent),
    }
    stored = infer_resolver_context(
        schema_metadata=table.schema.metadata,
        artifact_meta=meta,
        context=merged_context,
        sandbox_registry=sandbox_registry,
    )
    overrides = dict(root_overrides or {})
    if path_resolution == "absolute":
        roots = {**stored.artifact_roots, **overrides}
    elif path_resolution == "relative":
        roots = _relative_artifact_roots(
            stored.artifact_roots, artifact_id=artifact_id, path=path, overrides=overrides
        )
    else:
        raise ValueError(f"unknown path_resolution: {path_resolution!r}")
    resolver_context = ResolverContext(stored.sandbox_registry, roots, path_resolution, overrides)
    return LazyTable.from_table(
        table,
        artifact_id=artifact_id,
        path=path,
        meta=meta,
        resolver_context=resolver_context,
        context=merged_context,
        final_columns=final_columns,
    )


def _relative_artifact_roots(
    stored_roots: Mapping[str, str],
    *,
    artifact_id: ArtifactId,
    path: Path,
    overrides: Mapping[str, str],
) -> dict[str, str]:
    """실제로 연 artifact 위치를 기준으로 namespace별 root를 다시 계산한다.

    자기 namespace는 연 디렉터리, ``<name>@<version>`` 형식의 다른 namespace는 저장 루트
    아래 ``<name>/<version>``으로 계산한다. 그 디렉터리가 없을 때만 저장된 절대 경로로
    대체하고 경고한다. ``overrides``는 마지막에 덮어써 최우선으로 적용한다.
    """

    storage_root = Path(overrides.get("default", path.parent.parent))
    roots: dict[str, str] = {"default": str(storage_root)}
    for namespace, stored_dir in stored_roots.items():
        if namespace in ("default", artifact_id.text) or namespace in overrides:
            continue
        name, at, version = namespace.rpartition("@")
        if not at or not name:
            roots[namespace] = stored_dir
            continue
        candidate = storage_root / name / version
        if candidate.is_dir():
            roots[namespace] = str(candidate)
            continue
        warnings.warn(
            f"artifact {namespace}가 상대 위치 {candidate}에 없어 저장된 경로 {stored_dir}로 대체합니다",
            ArtifactPathFallbackWarning,
            stacklevel=3,
        )
        roots[namespace] = stored_dir
    roots[artifact_id.text] = str(path)
    roots.update(overrides)
    return roots
