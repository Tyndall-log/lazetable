# LazeTable Usage Guide

## What It Is

`lazetable` is a table-oriented artifact runtime.

It is designed for datasets where:

- row metadata should stay light
- large values should live outside the main table
- those large values should be loaded lazily
- derived artifacts should be built through a structured pipeline

At the moment, the core ideas are:

- `LazyTable`
- `Payload` / `PayloadType`
- `ArtifactBuilderBase`

---

## Install

This project currently uses `uv`.

```powershell
cd C:\ai\lazetable
uv sync --extra dev
```

Run tests:

```powershell
uv run pytest
```

---

## Artifact Layout

Every artifact uses the same layout:

```text
<artifact_dir>/
  artifact.sqlite
  payload/
```

Meaning:

- `artifact.sqlite`
  - row metadata, payload ref, dependency, build journal, statistics
- `payload/`
  - large payload files written outside the table

---

## Core Concepts

### `LazyTable`

`LazyTable` reads a SQLite-backed artifact table and gives row access through
`ParsedRow`.

Lazy payload fields are reconstructed from `[payload_*]field_name` metadata.

### `PayloadType`

A `PayloadType` defines how a large value is written to disk and later loaded
back.

It owns:

- `payload_id`
- `default_extension`
- `dump_to_path(...)`
- `load_from_path(...)`

### `Payload`

`Payload` is a declaration object used in output rows while building artifacts.

It tells the library:

- this field should be externalized
- which payload type should handle it
- what raw value should be saved

### `PackedPayload` (묶음 payload, 0.7.0)

`Payload`는 행·칸마다 파일 하나(`payload/<row_id>/<field>.<ext>`)를 만든다. 작은 payload가 수십만 개면 파일 수가
문제가 되므로, `payload_type.packed(data)`로 선언하면 artifact의 묶음 파일 `payload/packs/pack-NNNNNN.bin`에 이어 붙인다.

```python
row = {"mesh_id": mid, "mesh": MeshType().packed(mesh)}
```

- 행에는 묶음 파일 ref(`[payload_ref]`), 시작 위치(`[payload_pack_offset]`), 길이(`[payload_size_bytes]`),
  그 구간의 sha256(`[payload_sha256]`)이 남는다. 읽을 때는 그 구간만 읽는다.
- 같은 artifact 안에서 바이트가 같으면(sha256) 한 번만 쓴다(`WriterConfig(pack_dedup=False)`로 끈다).
- 묶음 파일 하나의 최대 크기는 `WriterConfig(pack_max_bytes=...)`(기본 2 GiB). 넘으면 다음 파일로 넘어가고,
  더 큰 payload 하나는 혼자 파일 하나를 쓴다.
- 빠르게 쓰려면 타입에 `dump_to_bytes(data, *, metadata) -> (bytes, extra_meta)`와
  `load_from_bytes(data, *, metadata)`를 구현한다. 없으면 임시 파일로 `dump_to_path`·`load_from_path`를 부른다
  (이때 `load_from_path`가 파일을 계속 붙잡으면 안 된다).
- 재개 빌드는 새 묶음 파일부터 쓰고, 이미 커밋된 구간은 다시 쓰지 않는다. 앞 실행이 쓰다 만 바이트는 참조되지 않는다.
- 다른 artifact의 묶음 payload를 가리키려면 `external_ref(ref, pack_offset=..., size_bytes=..., sha256=...)`.
- `SQLiteArtifactStore.validate_payloads(artifact_dir)`는 묶음 payload의 구간 길이와 sha256을 확인한다.
- SQLite schema 2(`payloads.byte_offset`). schema 1 artifact도 그대로 열리고, 이어 쓰면 2로 올라간다.

### 칸별 완성 행과 큰 칸 (0.8.0)

완성 행은 칸마다 SQL 열로 저장한다(SQLite schema 3). 열 때 JSON을 풀지 않고 가벼운 칸만 읽는다.

- 본 표 `final_rows(row_order, unique_key, c0000, ...)`: 가벼운 칸. 칸 이름·타입은
  `artifact.metadata_json`의 `final_columns`.
- 큰 칸: 평균 값이 1 KiB보다 크고 합이 4 MiB보다 큰 str·bytes·json 칸. 칸마다
  `final_col_<sql>(row_order, value)` 표에 zstd(레벨 3)로 압축해 둔다.
- `LazyTable.table`(Arrow)에는 큰 칸이 없고 숨은 칸 `__row_order__`가 있다. 행을 꺼낼 때
  (`t[i]`, `for row in t`) 큰 칸을 1,000행 묶음으로 읽는다. 자르기·조인 뒤에도 따라간다.
- `t.load_columns(["slots_json"])`은 그 칸을 순서대로 한 번 훑어 Arrow 열로 붙인 새 표,
  `LazyTable.open(path, prefetch=True)`는 열 때 모든 큰 칸을 읽는다(전체를 여러 번 도는 학습용).
- `t.column_names`는 큰 칸을 포함한 논리 칸 이름이다.
- 타입이 섞인 칸(예: int와 str)은 JSON 글로 저장하고 행으로 꺼낼 때 원래 값으로 푼다.

0.7 이하 artifact(행 JSON `final_output_rows`)는 열리지 않는다. 다시 빌드하지 않고 바꾼다.

```powershell
uv run python -m lazetable.migrate <artifact 폴더> [<artifact 폴더> ...]
```

변환은 `artifact.sqlite` 안에서만 하고(저널·payload·content_hash 그대로), 모든 행을 원래 행과
대조한다. 정본 case 표(36,991행, 행 JSON 2.7 GB)는 91초, NAS에서 열기는 34.2초 → 0.7초.

### `ArtifactBuilderBase`

`ArtifactBuilderBase` is the main build contract.

Required class fields:

- `artifact_name`
- `artifact_version`
- `unique_keys`

Optional class field:

- `executor_config`

Main entrypoint:

- `builder.build(...)`

Main hook methods:

1. `prepare_table(...)`
2. `transform_row(...)`
3. `transform_batch(...)`
4. payload lowering + save
5. `finalize_manifest(...)` → `FinalizeResult`

---

## Important Rules

### Unique Keys Are Required

Every builder must explicitly declare unique keys.

Example:

```python
unique_keys = [("id",)]
```

or

```python
unique_keys = [("arch_uid", "fdi")]
```

The first declared key is currently treated as the primary key for:

- duplicate checking
- deterministic row id generation
- payload directory naming

### Stacking CPU/GPU Nodes With `pipeline()`

Instead of `transform_row` and `transform_batch`, a builder can return a list of nodes.

```python
from lazetable import ArtifactBuilderBase, ExecutorConfig, Node


class MyBuilder(ArtifactBuilderBase):
    ...

    def pipeline(self):
        return [
            Node("load", self.load),
            Node("distance", self.distance, device="gpu", min_items=8, max_items=32),
            Node("mesh", self.mesh),
        ]

    def distance(self, items, context):
        # each item is a Group; groups=None gives one-row groups, so g[0] is the row.
        # returns one result per input: None (drop), dict, or list[dict] (fan-out)
        return [{**g[0], "field": ...} for g in items]
```

- Every node receives a list of `Group`s. A `Group` behaves like a list (`len`, iteration,
  indexing) and has `.key`. With `groups=None` (default) each group holds one row: the previous
  node's result, or the source row for the first node.
- `ExecutorConfig(row_workers=N, row_executor="process")` sets the CPU workers. GPU nodes always
  run on one dedicated thread of the main process; initialize GPU state inside the node function.
- A node can run once `min_items` groups are queued and takes up to `max_items` (default
  `min_items`). When no more groups can arrive, it runs with fewer than `min_items`. These only
  batch calls; they never split or merge groups.
- Later nodes are scheduled first. A full `max_queue` on the next node pauses the node before it.
- A failed multi-group call is retried one group at a time. Only groups that still fail are
  recorded as failed, the others continue, and `build()` raises at the end. A later build retries.
- Worker count and batch limits are not part of the build signature, so they must not change results.
- `BuildResult.node_stats` reports rows, calls, seconds and errors per node.
- With `row_executor="process"`, groups are pickled between the main process and workers on every
  node boundary, so large arrays are copied.
- `context.parents` maps `"<name>@<version>"` (and `"<name>"` when unique) to the parent tables.
- Output rows carry `__sources__`: the source row numbers the row came from.

### Grouping rows into nodes (n:1, n:n)

`Node(..., groups=...)` makes the node receive rows of the previous node (the source rows for the
first node) grouped by a rule. `self.grouping` builds the common rules:

```python
class TeethFromPieces(ArtifactBuilderBase):
    def pipeline(self):
        g = self.grouping
        return [
            Node("decode", decode_piece),                                       # one row at a time
            Node("split", split_teeth, device="gpu",
                 groups=g.by_columns("case_key", "jaw")),                       # pieces of one arch
        ]

def split_teeth(groups, context):
    out = []
    for g in groups:            # g.key == (case_key, jaw), g is the list of pieces
        out.append([{"tooth_key": ..., "fdi": fdi} for fdi in ...])            # 1:n per group
    return out
```

- `g.by_columns("a", "b")`: rows with equal values form one group (key is the value, or a tuple).
- `g.by_list_column("cases")`: a row joins one group per value of the list column (overlap).
- `g.by_key(fn, uses=("a",))`: key computed by `fn(item)`.
- Any callable `groups=fn(items) -> [Group(members, key=...), ...]` for free-form groups. `items`
  are `ItemMeta` objects (`.id`, `.values`, `.sources`) holding only JSON-like meta values.
- A row may be in several groups. A missing key becomes the hash of the member ids. An empty group,
  the same member twice in one group, or the same key twice raises `GroupingError`.
- Groups on the first node are planned before running (from the source rows). Groups on a later
  node are a barrier: the stage before it writes each finished group's results to
  `stages.sqlite` (meta values as JSON, full rows pickled) and the next stage reads only its own
  members. Finished stage units are not recomputed after a restart. If any unit of a barrier stage
  fails, the build stops before grouping (the next groups need all results); a rerun retries only
  the failed units. `ExecutorConfig(stage_cache_mb=...)` caps the SQLite page cache of that store,
  and `keep_stages=True` keeps it after the build.
- The commit unit of the artifact is a group of the last stage. Each group's plan hash is stored
  and a resumed build with a different plan fails.

### `transform_batch(...)` Must Preserve Cardinality

`transform_batch(...)` is not allowed to expand or shrink item count.

If input length and output length differ, `lazetable` raises
`BatchCardinalityError`.

Use:

- `prepare_table(...)`
- `transform_row(...)`
- `finalize_manifest(...)`

for filtering, expansion, or reduction.

### Progress Tracking

The current build path uses a single progress bar:

- `total = len(prepared_rows)`
- progress is counted by completed input rows

## Build policy와 background writer

0.3부터 모든 builder 실행은 `BuildPolicy`를 명시한다.

```python
from lazetable import BuildPolicy, ExecutorConfig, WriterConfig

result = builder.build(
    storage_root=storage_root,
    parent_tables=[parent],
    policy=BuildPolicy(
        reuse_completed=True,
        resume_partial=True,
        retry_failed=True,
    ),
    executor_config=ExecutorConfig(row_workers=4, max_inflight=8),
    writer_config=WriterConfig(payload_workers=2, max_pending_writes=8),
)
```

- `reuse_completed`: signature가 같은 완성 artifact를 열고 전체 빌드를 건너뛴다.
- `resume_partial`: 같은 signature의 `.building` artifact에서 완료 source row를 건너뛴다.
- `retry_failed`: journal에 실패한 source row가 있으면 다시 실행한다.
- `payload_workers`: main process 내부의 background 저장 thread 수다.
- `max_pending_writes`: 메모리에 대기할 수 있는 최대 저장 작업 수이며 backpressure
  상한이 된다.

`BuildResult.status`는 `built`, `resumed`, `reused` 중 하나다. 실제 table은
`BuildResult.table`에서 얻는다.

후처리는 `FinalizeResult`를 반환한다.

```python
from lazetable import FinalizeResult


def finalize_manifest(self, rows, **kwargs):
    valid_count = sum(bool(row["is_valid"]) for row in rows)
    return FinalizeResult(
        rows=rows,
        metadata={"normalization": "unit-sphere"},
        statistics={"rows": {"total": len(rows), "valid": valid_count}},
    )
```

Transform 결과는 `raw_output_rows`에 그대로 남고, 후처리 결과와 통계는 하나의
SQLite transaction으로 완성 행 표(`final_rows`·`final_col_*`)와 `statistics`에 기록된다. 후처리 중
중단되면 raw output 전체에서 후처리를 다시 실행한다.

Payload는 transform worker 안에서 저장하지 않는다. process worker에서 저장하면
계산과 파일 생명주기가 결합되고 journal transaction을 중앙에서 보장하기 어렵기
때문이다. 별도 writer process도 Windows에서 ndarray를 한 번 더 직렬화하므로 기본
구현은 main process의 thread pool을 사용한다.

빌드 디렉터리:

```text
artifact-name/
├── .version.building/
│   ├── payload/
│   └── artifact.sqlite
└── version/                    # 완성 후 atomic 전환
    ├── artifact.sqlite
    └── payload/
```

---

## Example 1: Define A Payload Type

```python
from pathlib import Path
import json

from lazetable import Payload, register_payload_type


class JsonPayloadType:
    payload_id = "json_payload_v1"
    default_extension = "json"

    def dump_to_path(self, data, path: Path, *, metadata=None):
        path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        return {"encoding": "json"}

    def load_from_path(self, path: Path, *, metadata=None):
        return json.loads(path.read_text(encoding="utf-8"))

    def payload(self, data, **kwargs):
        return Payload(self, data, metadata=kwargs or None)


register_payload_type(JsonPayloadType)
```

---

## Example 2: Write An Artifact Directly

```python
from pathlib import Path

from lazetable import write_artifact


out_dir = Path(r"C:\tmp\toy\v1")

result = write_artifact(
    artifact_name="toy",
    artifact_version="v1",
    rows=[
        {
            "id": "row-1",
            "payload_field": JsonPayloadType().payload({"value": 3}),
        }
    ],
    out_dir=out_dir,
    artifact_roots={"default": str(out_dir.parent.parent)},
    unique_key_fields=("id",),
)
```

What happens:

- the payload is written under `payload/id=row-1/`
- the row is lowered into metadata form
- `artifact.sqlite`에 row metadata와 artifact metadata가 기록됨

---

## Example 3: Read With `LazyTable`

```python
from lazetable import LazyTable


table = LazyTable.open(r"C:\tmp\toy\v1")
row = table.first_row()

print(row.id)
print(row.payload_field)
```

`row.payload_field` is loaded lazily from the payload file.

### Path resolution

Payload refs are stored as `art://<name>@<version>/payload/...`. When an artifact is opened,
each namespace is mapped to a directory in this order:

1. `root_overrides` — `{"<name>@<version>" or "default": path}` passed to `open_artifact()`,
   `LazyTable.open()`, `ArtifactStore.open()`, `LazyTable.join_parents()`, or set as a store
   default in `ArtifactStorePaths`. Relative values are joined to the store root (or, without a
   store, to the opened artifact's storage root) and resolved. Wins in both modes.
2. `path_resolution="relative"` (default) — the opened artifact maps to the directory it was
   opened from; other `<name>@<version>` namespaces map to `<storage root>/<name>/<version>`.
3. The absolute `artifact_roots` stored in `artifact.sqlite` — used directly with
   `path_resolution="absolute"` (0.3.x behavior), and in relative mode only when the relative
   artifact directory does not exist, with an `ArtifactPathFallbackWarning`.

Parents opened through `join_parents` use the same rule for both where the parent artifact is
opened and how its payload refs resolve. A table remembers its rule, so a later
`table.join_parents()` follows it. Read-only SQLite connections accept UNC paths
(`\\host\share\...`, including `\\?\UNC\...`).

### Joins never overwrite

`join_parents()` and `LazyTable.join()` follow the same rules (`ArtifactJoin`):

- The parent's key columns and its internal `__...` columns are not carried. Every other parent
  field (with its `[payload_*]`/`[row_view_*]` columns) is added as `rename[name]` or
  `prefix + name`.
- If an added name already exists, `ColumnConflictError` is raised. Nothing is overwritten.
- `how="strict"` (default) requires a parent for every child row, `"inner"` drops child rows
  without a parent, `"left"` keeps them with empty parent fields. Duplicate parent keys raise
  `JoinKeyError`. Child row order is kept.
- `build()` checks this early: an output field that a parent join would add, a parent added name
  that collides with another parent's, or a missing child join key raises before rows are written.

```python
dependencies = [
    ArtifactDependency("mesh", "v1", join=ArtifactJoin(("jaw_mesh_id",), ("mesh_id",), prefix="jaw_")),
    ArtifactDependency("mesh", "v1", join=ArtifactJoin(("ant_mesh_id",), ("mesh_id",),
                                                       rename={"mesh": "antagonist_mesh"})),
]

labels = hook_labels.join(type_labels, on="unit_uid", prefix="type_", how="left")
```

## 학습용 DatasetIndex

SQLite는 artifact 정본이지만 학습 epoch마다 query하지 않는다. 필요한 split과 필드를
한 번 preload하여 `DatasetIndex`를 만든다.

```python
index = table.to_dataset_index(
    where={"split": "train", "is_valid": True},
    fields=["id", "fdi", "mesh", "sdf_pool"],
)
```

Torch DataLoader protocol과 호환되는 wrapper:

```python
dataset = index.to_torch_dataset(sample_adapter)
encoded_index = dataset.encode_index(10, epoch=3)
sample = dataset[encoded_index]
```

`TorchDatasetAdapter` 자체는 torch를 import하지 않는다. 실제 DataLoader 통합을
검증하거나 사용할 때만 `torch` extra를 설치한다.

## Parquet export

Parquet은 artifact 정본이 아니라 선택적 snapshot이다.

```python
table.export_parquet(Path(r"C:\tmp\exports\artifact.parquet"))
```

export는 원본 `artifact.sqlite`를 수정하지 않는다.

---

## Example 4: Build An Artifact Through A Builder

```python
from pathlib import Path

from lazetable import ArtifactBuilderBase, BuildPolicy


class DoubleValueBuilder(ArtifactBuilderBase):
    artifact_name = "double_values"
    artifact_version = "v1"
    unique_keys = [("id",)]

    def transform_row(self, row, *, row_idx, parent_rows, build_context, seed_plan=None):
        return {
            "id": row["id"],
            "value_x2": int(row["value"]) * 2,
        }


result = DoubleValueBuilder().build(
    storage_root=Path(r"C:\tmp"),
    policy=BuildPolicy(),
    build_context={
        "input_rows": [
            {"id": "a", "value": 2},
            {"id": "b", "value": 5},
        ]
    },
)

artifact = result.table
```

---

## Example 5: Use `transform_batch(...)`

Use `transform_batch(...)` when:

- row items should be processed in batches
- main-process batch compute is needed
- item count stays exactly the same

```python
from lazetable import ArtifactBuilderBase


class BatchedBuilder(ArtifactBuilderBase):
    artifact_name = "batched_values"
    artifact_version = "v1"
    unique_keys = [("id",)]

    def transform_row(self, row, *, row_idx, parent_rows, build_context, seed_plan=None):
        return {
            "id": row["id"],
            "value": int(row["value"]),
        }

    def transform_batch(self, items, *, batch_idx, parent_rows, build_context, seed_plan=None):
        return [
            {
                "id": item["id"],
                "value_plus_one": item["value"] + 1,
            }
            for item in items
        ]
```

Important:

- input and output lengths must match exactly
- `items` is `list[dict[str, Any]]`

---

## Example 6: Configure The Executor

```python
from lazetable import ArtifactBuilderBase, ExecutorConfig


class ProcessBuilder(ArtifactBuilderBase):
    artifact_name = "process_builder"
    artifact_version = "v1"
    unique_keys = [("id",)]
    executor_config = ExecutorConfig(
        row_workers=4,
        batch_size=32,
        row_executor="process",
    )
```

Notes:

- default row executor is currently `process`
- process mode requires the builder object to be pickleable

---

## Example 7: SQL 질의 (0.9)

완성 artifact는 SQLite 파일이라 SQL로 질의할 수 있다. 연결은 읽기 전용이고, 표는 논리 칸 이름으로 된 뷰
`rows`로 보인다(`__row_order__`·`__unique_key__` 포함). 큰 칸(lazy)은 풀어서 보이며 쓰지 않으면 풀지 않는다.

```python
t = LazyTable.open(path)
t.query("SELECT source, count(*) AS n FROM rows GROUP BY source")   # → pyarrow.Table
t.query("SELECT json_extract(doc, '$.i') FROM rows WHERE n = ?", [7])
t.where("source = ? AND read_status != 'ok'", ["exocad"])           # → LazyTable(순서 유지, 다시 where 가능)
t.get("abc")                         # unique_keys[0] 값으로 한 행(UNIQUE 인덱스)
t.get(source="b", n=4)               # 칸=값으로 한 행(여러 행이면 ValueError)
t.query("SELECT r.id, o.label FROM rows r JOIN other o USING(id)", attach={"other": other_table})
con = t.connect()                    # sqlite3 연결을 직접(뷰 rows, 함수 unz·unz_text)
```

- 질의는 artifact의 모든 행을 본다. `where`의 결과만 지금 표(이미 거른 행)와 겹친다.
- 조인(`join_parents`)·`transform` 결과는 질의할 수 없다. 부모 표는 `attach`로 붙인다.
- payload 칸은 SQL 안에서 참조 정보(글)로만 보인다. 바이트는 행에서 연다.

인덱스는 빌더에서 선언한다. 완성 표는 읽기 전용이라 열 때 만들 수 없다.

```python
class CaseBuilder(ArtifactBuilderBase):
    unique_keys = [("row_key",)]
    index_columns = ["source", ("source", "read_status")]   # 가벼운 칸만, 행·content_hash는 그대로
```

## Current Limitations

These parts are still draft-level:

- payload save is not yet a fully separate public pipeline stage
- `transform_batch(...)` order preservation is assumed by the executor contract
- seed derivation policy is still minimal
- builder duplicate detection is implemented, but multi-key alternatives are not
  yet fully generalized beyond the primary key

---

## Recommended Mental Model

Think of `lazetable` as:

1. a lightweight row table
2. plus external payload files
3. plus a structured artifact builder runtime

Short version:

> Keep tables small, keep payloads external, and make artifact identity explicit.
