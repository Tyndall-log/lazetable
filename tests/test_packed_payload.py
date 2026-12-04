"""묶음 payload(``PackedPayload``): 행마다 파일을 만들지 않고 묶음 파일에 이어 붙인다."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from lazetable import (
    ArtifactBuilderBase,
    BuildPolicy,
    ExecutorConfig,
    LazyTable,
    PayloadTypeBase,
    WriterConfig,
    register_payload_type,
    write_artifact,
)
from lazetable.sqlite_store import SQLiteArtifactStore


@register_payload_type
class BytesPayloadType(PayloadTypeBase):
    """바이트 그대로(빠른 길: dump_to_bytes·load_from_bytes)."""

    payload_id = "packed_test_bytes_v1"
    default_extension = "bin"

    def dump_to_bytes(self, data, *, metadata=None):
        return bytes(data), {"kind": "raw"}

    def load_from_bytes(self, data, *, metadata=None):
        return data

    def dump_to_path(self, data, path: Path, *, metadata=None):
        path.write_bytes(bytes(data))
        return {}

    def load_from_path(self, path: Path, *, metadata=None):
        return path.read_bytes()


@register_payload_type
class PathOnlyJsonType(PayloadTypeBase):
    """경로 API만 있는 타입(임시 파일 대체 길)."""

    payload_id = "packed_test_json_v1"
    default_extension = "json"

    def dump_to_path(self, data, path: Path, *, metadata=None):
        path.write_text(json.dumps(data), encoding="utf-8")
        return {"encoding": "json"}

    def load_from_path(self, path: Path, *, metadata=None):
        return json.loads(path.read_text(encoding="utf-8"))


def _write(tmp_path: Path, rows, **kwargs):
    out_dir = tmp_path / "packed" / "v1"
    result = write_artifact(
        artifact_name="packed",
        artifact_version="v1",
        rows=rows,
        out_dir=out_dir,
        artifact_roots={"default": str(tmp_path)},
        unique_key_fields=("id",),
        **kwargs,
    )
    return out_dir, result


def _payload_files(out_dir: Path) -> list[str]:
    return sorted(
        p.relative_to(out_dir).as_posix() for p in (out_dir / "payload").rglob("*") if p.is_file()
    )


def test_packed_rows_share_one_file_and_roundtrip(tmp_path: Path) -> None:
    values = [b"alpha", b"beta", b"alpha", b"", b"gamma" * 100]
    rows = [{"id": f"r{i}", "blob": BytesPayloadType().packed(v)} for i, v in enumerate(values)]
    out_dir, result = _write(tmp_path, rows)

    assert _payload_files(out_dir) == ["payload/packs/pack-000001.bin"]
    lowered = result.lowered_rows
    assert lowered[0]["[payload_ref]blob"] == "art://packed@v1/payload/packs/pack-000001.bin"
    assert lowered[0]["[payload_kind]blob"] == "raw"
    # 같은 바이트는 같은 구간(중복 제거)
    assert lowered[2]["[payload_pack_offset]blob"] == lowered[0]["[payload_pack_offset]blob"]
    assert (out_dir / "payload/packs/pack-000001.bin").stat().st_size == len(
        b"alpha" + b"beta" + b"" + b"gamma" * 100
    )

    table = LazyTable.open(out_dir)
    assert [row.blob for row in table] == values
    store = SQLiteArtifactStore(out_dir / "artifact.sqlite")
    assert store.validate_payloads(out_dir) == 4  # 서로 다른 구간 4개
    assert table.meta["storage_format_version"] == 2


def test_path_only_type_is_packed_through_temp_file(tmp_path: Path) -> None:
    rows = [{"id": "a", "doc": PathOnlyJsonType().packed({"x": [1, 2]})}]
    out_dir, result = _write(tmp_path, rows)
    assert result.lowered_rows[0]["[payload_encoding]doc"] == "json"
    assert LazyTable.open(out_dir).first_row().doc == {"x": [1, 2]}
    assert _payload_files(out_dir) == ["payload/packs/pack-000001.bin"]


def test_validate_detects_corrupted_slice(tmp_path: Path) -> None:
    rows = [{"id": "a", "blob": BytesPayloadType().packed(b"0123456789")}]
    out_dir, _ = _write(tmp_path, rows)
    pack = out_dir / "payload/packs/pack-000001.bin"
    data = bytearray(pack.read_bytes())
    data[3] ^= 0xFF
    pack.write_bytes(bytes(data))
    with pytest.raises(ValueError, match="hash mismatch"):
        SQLiteArtifactStore(out_dir / "artifact.sqlite").validate_payloads(out_dir)


def test_truncated_pack_is_reported_on_read_and_validate(tmp_path: Path) -> None:
    rows = [{"id": "a", "blob": BytesPayloadType().packed(b"0123456789")}]
    out_dir, _ = _write(tmp_path, rows)
    pack = out_dir / "payload/packs/pack-000001.bin"
    pack.write_bytes(pack.read_bytes()[:4])
    with pytest.raises(ValueError, match="truncated"):
        SQLiteArtifactStore(out_dir / "artifact.sqlite").validate_payloads(out_dir)
    with pytest.raises(ValueError, match="truncated"):
        _ = LazyTable.open(out_dir).first_row().blob


def test_external_ref_points_into_another_artifacts_pack(tmp_path: Path) -> None:
    parent_dir, parent = _write(
        tmp_path, [{"id": "p", "blob": BytesPayloadType().packed(b"shared-bytes")}]
    )
    lowered = parent.lowered_rows[0]
    child_dir = tmp_path / "child" / "v1"
    write_artifact(
        artifact_name="child",
        artifact_version="v1",
        rows=[
            {
                "id": "c",
                "blob": BytesPayloadType().external_ref(
                    lowered["[payload_ref]blob"],
                    pack_offset=lowered["[payload_pack_offset]blob"],
                    size_bytes=lowered["[payload_size_bytes]blob"],
                    sha256=lowered["[payload_sha256]blob"],
                ),
            }
        ],
        out_dir=child_dir,
        artifact_roots={"default": str(tmp_path), "packed@v1": str(parent_dir)},
        unique_key_fields=("id",),
    )
    assert not (child_dir / "payload" / "packs").exists()
    assert LazyTable.open(child_dir).first_row().blob == b"shared-bytes"


def test_schema_v1_artifact_still_opens_and_validates(tmp_path: Path) -> None:
    rows = [{"id": "a", "blob": BytesPayloadType().payload(b"whole-file")}]
    out_dir, _ = _write(tmp_path, rows)
    sqlite_path = out_dir / "artifact.sqlite"
    connection = sqlite3.connect(sqlite_path)
    connection.execute("ALTER TABLE payloads DROP COLUMN byte_offset")
    connection.execute("UPDATE schema_info SET value='1' WHERE key='schema_version'")
    connection.commit()
    connection.close()

    table = LazyTable.open(out_dir)
    assert table.first_row().blob == b"whole-file"
    assert table.meta["storage_format_version"] == 1
    store = SQLiteArtifactStore(sqlite_path)
    assert store.validate_payloads(out_dir) == 1
    assert store.packed_payload_slots() == []


class PackedResumeTransform(ArtifactBuilderBase):
    artifact_name = "packed_resume"
    artifact_version = "v1"
    unique_keys = [("id",)]

    def prepare_table(self, *, build_context=None, **kwargs):
        return [{"id": "a", "v": "same"}, {"id": "b", "v": "b-only"}, {"id": "c", "v": "same"}]

    def transform_row(self, row, *, build_context, **kwargs):
        sentinel = Path(build_context["sentinel"])
        if row["id"] == "b" and not sentinel.exists():
            sentinel.write_text("failed once", encoding="utf-8")
            raise RuntimeError("intentional interruption")
        return {"id": row["id"], "blob": BytesPayloadType().packed(row["v"].encode())}


def test_resumed_build_reuses_committed_slices_and_starts_new_pack(tmp_path: Path) -> None:
    builder = PackedResumeTransform()
    context = {"sentinel": str((tmp_path / "sentinel").resolve())}
    executor = ExecutorConfig(row_workers=0, batch_size=1)
    with pytest.raises(RuntimeError, match="intentional interruption"):
        builder.build(
            storage_root=tmp_path,
            build_context=context,
            policy=BuildPolicy(),
            executor_config=executor,
        )

    resumed = builder.build(
        storage_root=tmp_path,
        build_context=context,
        policy=BuildPolicy(reuse_completed=True, resume_partial=True, retry_failed=True),
        executor_config=executor,
        writer_config=WriterConfig(payload_workers=2, max_pending_writes=4),
    )
    assert resumed.status == "resumed"
    rows = list(resumed.table)
    assert [row.blob for row in rows] == [b"same", b"b-only", b"same"]

    out_dir = tmp_path / "packed_resume" / "v1"
    connection = sqlite3.connect(out_dir / "artifact.sqlite")
    slots = connection.execute(
        "SELECT relative_path, byte_offset FROM payloads ORDER BY source_idx"
    ).fetchall()
    connection.close()
    assert slots[0] == slots[2]  # c는 a가 커밋한 구간을 재사용
    assert slots[1][0] == "payload/packs/pack-000002.bin"  # 재개는 새 묶음 파일부터
    assert SQLiteArtifactStore(out_dir / "artifact.sqlite").validate_payloads(out_dir) == 2


def test_pack_max_bytes_rolls_over(tmp_path: Path) -> None:
    from lazetable.artifacts import PackWriter

    writer = PackWriter(tmp_path / "art", max_bytes=8, dedup=False)
    slots = [writer.append(data) for data in (b"12345", b"678", b"9", b"0123456789ABC", b"z")]
    writer.close()
    assert [Path(s.relative_path).name for s in slots] == [
        "pack-000001.bin",
        "pack-000001.bin",
        "pack-000002.bin",  # 5+3=8 다음 1바이트는 넘침
        "pack-000003.bin",  # 최대보다 큰 payload는 혼자
        "pack-000004.bin",
    ]
    assert [s.offset for s in slots] == [0, 5, 0, 0, 0]
