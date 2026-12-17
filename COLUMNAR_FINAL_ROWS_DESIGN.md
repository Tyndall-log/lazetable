# 완성 행을 칸별 SQL 열로 저장: 본 표 + 큰 칸 표 + zstd (설계안)

상태: 0.8.0에 구현(2026-12-17). 설계와 다른 점:

- 칸 순서는 첫 등장 순서가 아니라 이름순(0.7 열기와 같은 Arrow 칸 순서).
- 가벼운 json 칸(예: `__sources__` list)은 0.7처럼 Arrow 타입으로 추론해 둔다. 추론이 안 되는(타입이 섞인)
  칸만 JSON 글로 두고 행에서 푼다. 큰 json 칸은 글로 두고 행에서 푼다.
- 변환 명령은 `python -m lazetable.migrate`. `--drop-raw`는 만들지 않았다(저널은 그대로).
- 빌더에서 `lazy_columns`를 바꾸는 설정은 아직 없다(`auto` 고정, `SQLiteArtifactStore.finalize(lazy_columns=)`만).

## 1. 문제

지금 완성 artifact의 행은 `final_output_rows(row_order, unique_key, row_json)`에
**행 전체를 JSON 글 하나**로 넣는다. 그래서

- 칸 하나만 필요해도 모든 행의 `row_json` 전체를 읽고 `json.loads`한다.
- `open_artifact`가 열 때 모든 행을 읽어 `pa.Table.from_pylist`로 Arrow 표를 만든다.
- SQL의 열 선택·`WHERE`·인덱스를 쓸 수 없다.

실측(정본 `canonical-20261204-v2`, NAS, PC–NAS 1 Gbps):

| | case 표 | mesh 표 |
|---|---:|---:|
| 행 | 36,991 | 699,952 |
| `row_json` 합 | 2.71 GB | 0.41 GB |
| 열기 | 34.2 s | 13.3 s |
| └ 행 읽기 | 25.0 s | 4.4 s |
| └ `json.loads` | 4.9 s | 4.8 s |
| └ dict 정리·`from_pylist` | 3.1 s | 3.1 s |

0.2까지는 `manifest.parquet`(열 단위)였고, 0.3(`f81da77`)에서 재개 가능한 빌드를 위해
SQLite로 옮기면서 완성본도 행 JSON이 됐다. 재개용 저널로는 행 단위 SQLite가 맞지만,
완성본까지 같은 형식으로 둔 것이 문제다.

## 2. 목표와 지킬 것

목표

- 완성본의 각 칸을 진짜 SQL 열로 저장한다. 열 때 JSON을 풀지 않는다.
- 큰 칸은 본 표에서 떼어 칸마다 표로 두고, zstd로 압축하고, 접근할 때 읽는다.

지킬 것

- **재개**: 빌드 저널(`source_rows`, `raw_output_rows`, `payloads`, `failures`,
  `build_plans`, 장벽 단계 `stages.sqlite`)은 바꾸지 않는다.
- **행 순서**: 완성 행 순서는 지금과 같다(`finalize_manifest` 결과 순서 = `row_order`).
  여는 쪽 Arrow 표의 i번째 행 = `row_order` i.
- **unique key**: `unique_key TEXT NOT NULL UNIQUE` 그대로.
- **content_hash**: 계산식(`stable_hash(rows_with_keys)`)을 바꾸지 않는다.
  저장 형식·압축과 무관하게 같은 행이면 같은 해시.
- **payload**: payload 파일·묶음·`[payload_*]` 칸 규칙은 바꾸지 않는다.

하지 않는 것

- 빌드 저널을 열 구조로 바꾸기.
- 큰 칸을 payload로 옮기기(8.3절).
- 스트리밍 writer의 행마다 연결 열고 닫기 문제(별도 수정).

## 3. 저장 구조 (SQLite schema 3)

`final_output_rows`를 없애고 아래 표를 둔다. 모두 `finalize`의 한 트랜잭션에서 만든다.

### 3.1 칸 목록 → `artifact.metadata_json`

표를 따로 두지 않고 `artifact.metadata_json`의 `"final_columns"`에 넣는다.

```json
"final_columns": [
  {"name": "case_key",   "sql": "c0000", "kind": "str",  "storage": "inline"},
  {"name": "split",      "sql": "c0001", "kind": "str",  "storage": "inline"},
  {"name": "slots_json", "sql": "c0031", "kind": "str",  "storage": "lazy",
   "codec": "zstd", "non_null": <값 있는 행 수>, "raw_bytes": <원래 크기 합>, "stored_bytes": <압축 크기 합>}
]
```

- 순서 = 원래 칸 순서(첫 등장 순서).
- SQL 열 이름은 `c0000` 같은 짧은 이름. `[payload_ref]mesh`처럼 괄호·공백이 든 논리 이름을
  SQL에서 인용할 필요가 없다.
- `__unique_key__`는 넣지 않는다(`unique_key` 열이 담당).

### 3.2 본 표 `final_rows`

```sql
CREATE TABLE final_rows (
    row_order  INTEGER PRIMARY KEY,
    unique_key TEXT NOT NULL UNIQUE,
    c0000 <TYPE>, c0001 <TYPE>, ...    -- storage='inline'인 칸만
);
```

### 3.3 큰 칸 표 `final_col_<sql>`

`storage='lazy'` 칸마다 표 하나:

```sql
CREATE TABLE final_col_c0031 (
    row_order INTEGER PRIMARY KEY,     -- final_rows.row_order와 같은 값
    value     BLOB NOT NULL            -- zstd 압축 바이트
);
```

- 값이 NULL인 행은 넣지 않는다(없으면 NULL).
- 값은 kind에 맞게 바이트로 만든 뒤(str·json → UTF-8, bytes → 그대로) zstd 레벨 3으로 압축.
  프레임에 원래 크기를 넣는다(풀 때 한 번에 할당).
- 행 순서대로 넣는다 → 칸 하나의 페이지가 파일 안에서 거의 연속으로 모인다(실측 6,005 leaf가 116구간).

정본 case 표 예:

| 표 | 칸 | 압축 전 크기 |
|---|---|---:|
| `final_rows` | 가벼운 칸 29개 | 36 MB (leaf 47 MB, 압축 안 함) |
| `final_col_c0029` | `files_json` | 135 MB |
| `final_col_c0030` | `tree_json` | 143 MB |
| `final_col_c0031` | `slots_json` | 146 MB |
| `final_col_c0032` | `teeth_json` | 952 MB |
| `final_col_c0033` | `occurrences_json` | 1,072 MB |
| 합 | | 큰 칸 2.45 GB → 압축 0.55 GB, 파일 2.61 GB → **0.67 GB** |

mesh 표는 큰 칸이 없어 `final_rows`만 있다.

### 3.4 칸 타입 `kind`

finalize 때 모든 행을 보고 칸마다 정한다.

| kind | 조건(NULL 제외 모든 값) | inline SQL | Arrow | 읽을 때 |
|---|---|---|---|---|
| null | 모두 NULL | (열 없음) | null | `None` |
| bool | 모두 `bool` | INTEGER | bool | `bool` |
| int | 모두 `int`(bool 아님, int64 범위) | INTEGER | int64 | `int` |
| float | 모두 `float` | REAL | float64 | `float` |
| str | 모두 `str` | TEXT | string | `str` |
| bytes | 모두 `bytes` | BLOB | binary | `bytes` |
| json | 그 밖(list·dict·타입 섞임, `int`·`float` 섞임 포함) | TEXT(압축 JSON) | string | 9절 1번 |

- `int`·`float` 섞임을 float로 두면 `1`이 `1.0`이 되므로 json으로 둔다(값을 바꾸지 않는 쪽).
- json 칸은 Arrow에서 JSON 글(string)로 든다. Arrow 중첩 타입 추론(정본에서 140 s)을 하지 않는다.

### 3.5 큰 칸 정하기

- 기본(`lazy_columns="auto"`): 칸의 평균 값 크기 > 1 KiB **이고** 합 > 4 MiB면 lazy.
  - 정본 case 표: 위 5칸이 lazy(행 데이터의 98%), 나머지 29칸 inline.
  - 정본 mesh 표: 0칸.
- 직접 지정: `lazy_columns=["occurrences_json", ...]`, 또는 `lazy_columns=()`(모두 inline).
- 압축은 lazy 칸에만 한다(`codec="zstd"`, 레벨 3). inline 칸은 압축하지 않는다.
- 이 설정들은 저장 방식만 바꾸고 행 값·`content_hash`를 바꾸지 않는다
  → **빌드 서명에 넣지 않는다**(executor 설정과 같은 취급). 바꿔도 다시 빌드하지 않는다.

## 4. 쓰기 (finalize)

`finalize_manifest` 결과(`rows_with_keys`, 메모리에 있음)를 받아:

1. 칸 순서·kind·크기를 계산하고 inline/lazy를 정한다.
2. 한 트랜잭션에서
   - 옛 `final_*` 표 `DROP TABLE IF EXISTS` → `final_rows` 만들고 행 순서대로 넣기
   - lazy 칸마다 `final_col_<sql>` 만들고 행 순서대로 압축해 넣기
   - `statistics`, `artifact`(phase=completed, content_hash, metadata_json의 final_columns) 갱신
3. `content_hash`는 지금과 같은 식.

재개: DDL도 트랜잭션 안이므로 finalize 중 끊기면 전부 되돌아가고, 다음 실행이 저널에서
finalize를 다시 한다. 저널·payload는 이 단계에서 바뀌지 않는다.

압축은 행마다 독립이라 finalize 안에서 스레드로 나눌 수 있다(정본 case 표 단일 스레드 65 s).

## 5. 읽기

### 5.1 열기

1. `artifact.metadata_json`에서 `final_columns`를 읽는다.
2. `SELECT row_order, unique_key, <inline 열> FROM final_rows ORDER BY row_order`를
   칸별 Python 목록 → `pa.array(values, type=<kind 타입>)`. 추론·JSON 풀기 없음.
3. 숨은 칸 `__row_order__`(int64)를 Arrow 표에 둔다.
4. lazy 칸은 Arrow 표에 넣지 않고 `LazyColumn(sqlite_path, sql, kind, codec)`으로 들고 있다.

### 5.2 큰 칸 읽기

| 동작 | lazy 칸 처리 |
|---|---|
| `len`, `table`, `column_names` | `table`은 inline 칸만. `column_names`는 lazy 칸 이름도 포함 |
| `t[i]` (행 하나) | `__row_order__`로 lazy 칸마다 `SELECT value ... WHERE row_order=?` 또는 한 번의 `LEFT JOIN` |
| `iter_rows()`, `for row in t` | 묶음(기본 1,000행)마다 `row_order IN (...)` 한 번 |
| `t.load_columns(["slots_json"])` | 그 칸 표를 순서대로 한 번 훑어 Arrow 열로 붙인 새 LazyTable |
| 자르기·거르기·`join`·`transform` | `__row_order__`가 따라가므로 lazy 칸은 참조로만 따라감 |
| `to_dataset_index(where=, fields=)` | `where`·`fields`에 lazy 칸이 있으면 그 칸만 `load_columns` |
| `export_parquet` | 모든 lazy 칸을 읽어 함께 씀 |
| `open(..., prefetch=True)` | 열 때 lazy 칸 표까지 모두 순서대로 읽어 메모리에(전체를 여러 번 도는 학습용) |

- 연결은 `mode=ro&immutable=1`. LazyTable이 스레드마다 하나씩 재사용한다(행마다 열고 닫지 않음).
  다른 프로세스(DataLoader worker)로 넘어가면 그 프로세스에서 새로 연다.
- zstd 풀기 객체도 스레드마다 하나 재사용.
- json 칸을 행으로 꺼낼 때 처리는 9절 1번.

### 5.3 부모 조인

`join_parents`·`join`은 Arrow 표(inline 칸) 기준으로 조인한다. 부모의 lazy 칸은
부모 artifact 경로와 부모 `__row_order__`(조인 결과의 숨은 칸 `__row_order__@<부모>`)로 따라간다.

## 6. 옛 artifact

- 하위 호환 층은 두지 않는다. schema 3만 연다.
- 변환 명령:

```text
lazetable migrate-final <artifact_dir> [--lazy-columns auto|a,b,c] [--drop-raw]
```

  - `final_output_rows`를 읽어 3절 표를 만들고 `final_output_rows`를 지운 뒤 schema 3으로 올린다.
  - `content_hash`·payload·저널은 그대로. 변환 후 모든 행을 다시 읽어 `content_hash`가 같은지 확인한다.
  - `--drop-raw`: 완성본에는 필요 없는 `raw_output_rows`(행 JSON 사본)를 지우고 `VACUUM`.
    지우면 그 artifact를 저널에서 다시 finalize할 수 없으므로 기본은 끔(9절 2번).
- 정본 v2는 D의 로컬 사본에서 변환 → 검증 → NAS의 `artifact.sqlite` 두 개만 바꿔 올리고 SHA 대조.

## 7. 의존성

- `zstandard`(Python 3.13). Python 3.14부터는 표준 `compression.zstd`로 바꿀 수 있다.
- 다른 새 의존성 없음.

## 8. 측정 (2026-12-09~15, 정본 v2, NAS)

조건: 설정마다 캐시를 거치지 않은 새 사본(`robocopy /J`)을 NAS에 올려 처음 읽음. 연결은 측정 전에 열어 둠.
측정 코드는 저장소 밖 임시 폴더(`fmtbench`)에 있다. NAS 상태에 따라 같은 설정이 최대 2배까지
흔들렸으므로 20~30% 이내 차이는 같은 수준으로 본다.

### 8.1 형식 비교 (case 표)

| | 지금 | A: 표 하나 | az: 표 하나+zstd | B: 본+큰 칸 표 | **B+zstd** | Lance |
|---|---:|---:|---:|---:|---:|---:|
| 파일 | 5.5 GB | 2.52 GB | 0.62 GB | 2.61 GB | **0.67 GB** | 0.59 GB |
| 가벼운 칸 열기 | 34.2 s | 16.4 s | 9.5 s | 0.69 s | **0.65~1.0 s** | 0.19 s |
| `slots_json` 칸 전체 | — | 16.6 s | 2.5 s | 1.8 s | **0.40~0.7 s** | 0.32 s |
| 행 읽기 최대(행/초) | — | 740 | 2,389 | 640 | **~2,300~2,500** | 176 |

- Arrow IPC(압축 없음, 1,024행 묶음)는 열기 21 s(파일 통째로 미리 읽힘), 행 읽기 행당 ~100 ms로 제외.
- Lance는 열기·칸 읽기가 가장 빠르나, 스레드를 늘려도 행 읽기가 늘지 않음(case 170, mesh 450 행/초).

### 8.2 mesh 표 (큰 칸 없음 → B·B+zstd = A)

| | A | Lance |
|---|---:|---:|
| 열기 | 4.6 s | 0.9 s |
| 행 읽기 최대(행/초) | 42,678 | 450 |

### 8.3 큰 칸을 payload로 두는 경우

| | B+zstd | payload 칸별 파일 | payload 섞인 파일(지금 PackWriter) |
|---|---:|---:|---:|
| 본 표 | 31칸 | 66칸(위치 칸 7×5), 108 MB | 66칸, 104 MB |
| 열기 | 0.69~0.85 s | 1.5 s | 1.5 s |
| `slots_json` 칸 전체 | 0.40~0.49 s | 0.23 s | 18~22 s |
| 행 읽기 최대(행/초) | ~2,400 | ~2,300~3,150 | ~2,300 |

payload 칸별 파일은 B+zstd와 비슷하지만 위치 칸 때문에 열기가 2배이고 파일 수가 늘어난다.
섞인 파일은 칸 읽기가 묶음 파일을 통째로 읽는다. → 큰 칸은 payload로 두지 않는다.

### 8.4 병목

- 행 읽기 시간의 96~99%가 SQLite 조회(= NAS 페이지 읽기). zstd 풀기 1~4%.
- B+zstd 행 읽기(32행 묶음, 설정마다 새 사본): 1스레드 617 → 4: 1,586 → 16: 2,422 → 64: 2,478 행/초.
  16스레드쯤에서 멈춤(받는 양 약 37 MB/s로 회선 한계 아래 → NAS 요청 처리 또는 GIL로 추정).
- 표 하나(A·az)가 열기에서 느린 이유: 행마다 overflow 페이지가 leaf 사이에 끼어
  leaf가 흩어진다(az: leaf 25,368개가 17,617구간, 중앙 간격 5페이지). B 본 표는 leaf 11,540개가 52구간.

## 9. 정해야 할 것

1. json 칸을 행으로 꺼낼 때 자동으로 풀지, 글로 줄지. 자동으로 풀면 정본 빌더의 `*_json`
   글 칸을 list/dict로 돌려줘도 되지만, 정본 칸 이름·값이 바뀌므로 정본 쪽 결정이 따로 필요하다.
2. `migrate-final --drop-raw`를 정본에 쓸지.
3. `prefetch=True`의 기본값(학습 쪽 DataLoader에서 프로세스 여러 개로 읽는 경우는 아직 안 잼).

## 10. 검증

단위 테스트(작은 합성 표)

- 행 순서: 무작위 순서로 완료된 source → `row_order`가 지금 형식과 같은지.
- 재개: 빌드 중간 강제 종료 → 재개 → 지금 형식과 같은 행·`content_hash`.
- finalize 중 예외 → 옛 상태로 되돌아가고 다음 실행에서 완성.
- kind 왕복: bool/int/float/str/bytes/None/list/dict/섞임 → 읽은 값이 쓴 값과 `==`이고 타입도 같음.
- lazy 칸: `t[i]`, 자르기·거르기·join 뒤 `t[i]`, `iter_rows`, `load_columns`, `prefetch`가
  모두 inline 저장(`lazy_columns=()`)과 같은 값.
- `lazy_columns` 설정만 바꿔 다시 실행 → 다시 빌드하지 않음(reused).
- `migrate-final` 전후 모든 행·`content_hash` 같음.

실측: 정본 v2를 변환한 사본으로 8.1절 B+zstd 숫자가 재현되는지(열기 ~1 s, 칸 전체 < 1 s,
행 읽기 16스레드 ~2,000행/초 이상).

## 11. 바뀌는 코드

- `sqlite_store.py`: schema 3, `finalize`(본 표·큰 칸 표·압축), `final_rows` 대신
  `read_inline_columns`·`read_lazy(sql, row_orders)`·`scan_lazy(sql)`, 버전 확인.
- `artifacts.py`: `open_artifact`(Arrow를 열 단위로), 칸 kind·lazy 판정, 조인에서 `__row_order__`.
- `core.py`: `LazyTable`에 lazy 칸 목록·`load_columns`·`prefetch`·행 꺼낼 때 lazy/json 처리.
- `transforms.py`: `lazy_columns`·codec 설정(서명 제외), finalize 호출.
- `datasets.py`: `where`·`fields`에 lazy 칸이 있을 때.
- 새 `migrate.py` + CLI.
- 버전: 0.8.0(저장 형식 변경, 옛 형식 열기 없음).
