# 장애인 이동편의 공공데이터 멀티소스 수집·전처리 툴

![version](https://img.shields.io/badge/version-v1.27.2-blue)

## 개요
장애인 이동편의·편의시설 관련 공공데이터를 소스별 수집 어댑터로 수집해, 파일 저장·정제·DB 적재까지 처리하는 Python 기반 툴입니다.
`--ext-sys` 로 수집 대상 소스를 선택하며, 미지정 시 KOSIS 가 default 입니다(후방호환).

- 수집 어댑터 7종 — KOSIS 통계 / 한국관광공사 무장애여행(TOUR_BF_API) / 경기버스정보 노선·저상버스(GBIS·GBIS_LOWFLOOR) / 경기데이터드림 공중화장실(GG_TOILET) / 철도 역사 편의시설(KORAIL_CONV) / 장애인편의시설(KOWSI_FACL)
- 옵션에 따라 파일 저장만 또는 DB 적재까지 수행
- 통합 테이블 자동 이관 · 과거 데이터 정리
- 보조기기 수리센터·충전기 등 CSV 원천 적재 스크립트 별도 제공
- 현행 아키텍처: [docs/design/107-current-architecture.md](docs/design/107-current-architecture.md)

> 이슈 #29 (v1.5.0) — 멀티 외부 API 소스 지원. `--ext-sys` CLI 또는 `EXT_SYS` 환경변수로 수집 대상 소스를 선택. 미지정 시 KOSIS 가 default (후방호환).

> v1.27.1 — 통계 이상 탐지 알림을 점수 상위 비율(0.5%) 대신 **최소 점수 0.3 이상**으로 고른다. 평가의 알림 비율 1% 운영점과 같은 기준이며, 원천에 문제가 없으면 목록이 비어 있게 된다.

> v1.27.0 — **데이터 분석 모델(머신러닝)** `analysis/` 추가. 지원고용 훈련 탈락 요인(이진 로지스틱 회귀), 장애 특성별 취업 직종군(다항 로지스틱 회귀), KOSIS 통계 이상 값 탐지(인위 오류 학습 분류 모델) 3종을 교차검증과 함께 돌려 결과를 분석 결과 테이블(`ana_*`)에 적재한다. 의존성은 `requirements-analysis.txt` 로 분리(분석 전용 가상환경), 정기 실행은 `scripts/run_analysis.sh`. 01 v1.20.0 과 함께 적용한다. 아래 「데이터 분석 모델」·`docs/ml/README.md` 참고.

> v1.25.1 — 좌표 보정의 주소 재검색 키를 `KAKAO_KEY_FILE` 로 다른 서비스 설정 파일에서 읽을 수 있게 했다(키 값을 옮겨 적지 않고 한 곳에서 관리).

> v1.25.0 — **적재 전 좌표 보정**. 이동편의 소스는 DB 에 넣기 전에 좌표를 본다 — 국내 범위(위도 33~39, 경도 124~132) 밖이면 위도·경도 맞바꾸기, 주소로 다시 찾기(카카오 로컬, `KAKAO_REST_API_KEY` 가 있을 때)로 고치고, 안 되면 비운다. 원천 값은 `ext_data` 에 그대로 남고 보정 건수는 실행 기록(`run_summary.log` 의 `coord=`)에 남는다. 아래 「적재 전 좌표 보정」 참고.

> v1.24.0 — **수집 데이터 품질 측정 모듈** `quality/` 추가. 데이터 명세서 규칙으로 수집 DB·비정형 파일을 검사해 품질 지표(프로파일링 정확도·통계적 다양성·전처리 품질 정확도·수집 자동화 비율·갱신·오류 레포트 정확도)를 산출한다. 사용법은 `docs/quality/README.md`.

> v1.23.0 — **전국 교통약자이동지원센터(장애인콜택시)** 정기 수집기 `STD_CALLTAXI` 추가. 공공데이터포털 표준데이터 OpenAPI 로 센터 목록·접수 전화·운영 시간·차량·요금을 받아 `poi_emergency_support`(`calltaxi`)에 원천 단위로 동기화한다(사라진 센터 논리삭제, 수기 확인 행과 주소가 겹치면 건너뜀). 01 v1.18.0 과 함께 적용한다. 아래 「교통약자이동지원센터 적재」 참고.

> v1.22.0 — 공공데이터포털 **장애인 파일데이터 22종** 정기 수집기 `ODCLOUD_DIS` 추가. 1차년도에 파일로 한 번 받아 두고 DB 에 없던 고용 기록·실적 11종, 시도별 복지 통계 3종, BF 인증 시설, 지원기관 목록 7종을 같은 원천의 최신 판으로 매월 확인해 적재한다. 고용 14종 수집기(`ODCLOUD_EMP`)의 명세·판·칸 검사·값 변환을 그대로 쓰고, 목록형 원천의 종류별 교체와 원천별 고유 칸(`detail` JSON)을 더했다. 01 v1.17.0 과 함께 적용한다. 아래 「장애인 파일데이터 적재」 참고.

> v1.20.1 — 고용 파일데이터 **지난 판 보충 준비**. 옛 판 이름의 기준일 표기 `_08/13/2020`(월/일/연)·`(2018년)`·`(2014년도)`(연도만 — 그해 12-31 로 본다)도 읽고, 지난 판에서 이름만 바뀐 칸(구인 정보 `일련번호`·`직종명`·`통상임금`·`구인등록일` 등, 훈련센터 `양성과정 이용자수`, 고용의무 `고용률(%)`, 연계고용 `연계고용사업장명`·`사업장유형`, 전문인력 양성교육 `과정명`·`교육시작일` 등, 표준사업장 `비고`)을 대응표에 별칭으로 더했다. 칸이 아예 없거나 구조가 다른 옛 판은 그대로 칸 검사에서 멈춘다.

> v1.20.0 — 고용 파일데이터 **지난 판 보존**. 모든 행에 원천 판 기준일 `src_base_dt`(01 v1.12.0)를 적고, 연도 칸이 없는 9개 표는 표 전체 교체 대신 **같은 판의 행만** 바꾼다(지난 판은 남는다). 급감 방어는 직전 판과 견준다. 판 지정(`ODCLOUD_EMP_EDITION`)으로 연도 없는 표의 지난 판도 보충할 수 있다.

> v1.19.0 — 공공데이터포털 **장애인 고용 파일데이터 14종** 정기 수집기 `ODCLOUD_EMP` 추가. 2025-07 에 한 번 넣고 멈춰 있던 `emp_dis_*` 표를, 포털이 파일데이터마다 자동으로 열어 주는 OpenAPI(odcloud)로 매월 확인해 새 판(기준일)이 올라오면 갱신한다. 판 추적은 기존 `sys_stats_src_api_info` 를 쓰고, 칸 대응표에 없는 칸이 나오면 말없이 버리지 않고 그 데이터셋만 실패시킨다. 01 v1.11.0 과 함께 적용한다. 아래 「장애인 고용 파일데이터 적재」 참고.

> v1.17.1 — 한국관광공사 무장애여행 목록을 **법정동 코드**(경기 41 · 안양 만안구 171 · 동안구 173)로 조회. 옛 지역 코드(31·17)로는 새로 등록·수정된 장소가 빠져 수집 건수가 10 → 8건으로 줄고 있었다(법정동 코드 기준 35건). 적재 범위(`경기도 안양시`) 안에서 원천에서 사라진 장소는 논리삭제하되, 응답이 절반 미만이면 삭제를 보류한다. 설정은 `.env.example` 의 `TOUR_LDONG_*`·`TOUR_BF_ADDR_FILTER`.

> v1.16.0 — 긴급대응 수리센터 전국 원천 2종 추가와 충전기 설치 지점 보존. 국민건강보험공단 **보조기기 급여 등록업소**(`scripts/load_nhis_assist_store_csv.py`, 전동휠체어 취급 전국 2,022건, 주소·전화 보유)와 중앙보조기기센터 **전국 보조기기센터 33곳**(`scripts/load_knat_center_csv.py`)을 넣는다. 지정업체 명부의 시군구는 사업장 위치가 아니라 수리비를 지원하는 관할이라, 등록업소 주소로 실제 위치를 채운다. 충전기는 01 v1.7.0 `install_desc` 를 채워 같은 건물의 설치 지점을 개별 행으로 보존한다(병합 시 195행 소실되던 문제).

> v1.15.0 — 무장애여행 편의정보 **원문 보존**(`poi_tour_bf_facility.detail_raw`, 01 v1.6.0)과 **보조기기 수리 서비스센터 적재**(`scripts/load_gg_assist_repair_csv.py` → `poi_emergency_support`) 추가. 원문을 남기면 판정 규칙이 바뀌어도 원천 재호출 없이 다시 파싱할 수 있고, "본관 옆 부스" 같은 위치 설명을 안내에 쓸 수 있다.
>
> v1.14.0 — 한국관광공사 무장애여행 파싱 정정. `flag_from_text` 가 '없' 만 보고 부정으로 판정해 "주출입구는 단차가 없어 휠체어 접근 가능함" 같은 **긍정 서술을 뒤집던** 문제를 고치고(안양 4건 실측), 접근로 정본인 `route` 필드와 `auditorium`(장애인 관람석)을 매핑에 추가했다. 안양 13건의 `slope_yn` 이 Y 4건에서 Y 11건으로 정정된다.
>
> v1.13.0 — 경기버스정보 **저상버스 노선현황(전일 기준)** 수집기 `GBIS_LOWFLOOR` 추가. 정적 노선 API 에 없던 `tran_bus_route_info.low_bus_yn` 을 페이지 표의 routeId 로 매일 갱신한다(01 v1.5.0 `low_bus_base_dt`). 경로 서비스의 저상버스 우선 모드가 1차 필터로 쓴다.
>
> v1.12.0 — 01 v1.4.0 컬럼 반영. 기구표 항목 「유도 및 안내 설비」→`guide_facility_yn`, 「장애인사용가능객실」→`accessible_room_yn`(숙박시설 외에는 판정하지 않아 NULL), 화장실 남녀공용 →`unisex_yn`. 기존 행은 `scripts/backfill_facility_eval_flags.py` 로 저장된 기구표 원문을 다시 파싱해 채운다(재수집 불필요).
>
> v1.11.0 — 경기데이터드림 **공중화장실 현황(제공표준)** 수집기 `GG_TOILET` 추가. 행안부 표준데이터가 좌표 제공을 중단(2025-02)해 17%였던 안양 좌표 보유율을 98%로 올린다. 원천 고유키가 없어 (이름+주소) 매칭으로 제자리 갱신·신규·논리삭제를 한 트랜잭션에서 처리한다.
>
> v1.10.0 — 국가철도공단 **역사 설비 CSV**(엘리베이터·화장실·장애인화장실·승강장·승강장이격거리, 수도권 1/4호선)를 설비 단위로 적재하는 `scripts/load_krna_station_csv.py` 추가. 헤더로 파일 종류를 자동 판별하며 01 v1.3.0 테이블 `poi_station_elevator_unit` / `poi_station_toilet_unit` / `poi_station_platform` 에 넣는다. 연 1회 파일 갱신이므로 배치 대상이 아니다.

> 이슈 #85 (v1.9.0) — GBIS 수집이 노선 메타에 이어 **경유정류소(정류장 좌표 + 노선-정류장 관계)** 까지 처리한다. 적재 테이블은 `tran_bus_route_info` / `tran_bus_station_info` / `tran_bus_route_station` 3종. 노선 메타만 갱신하려면 `GBIS_COLLECT_STATIONS=false`.

## 주요 기능
- DB에서 KOSIS API 연동 정보 조회
- KOSIS API로 데이터/메타 수집
- 날짜별 폴더 및 규칙에 맞는 파일명으로 저장
- 옵션에 따라 파일 저장만 또는 DB 삽입까지 수행
- 통계 데이터 통합 테이블 자동 이관
- 과거 데이터 자동 정리

## 실행 방법
```bash
# KOSIS (default, 후방호환)
python main.py --mode file
python main.py --mode db

# 다른 외부 소스 (예: 공공데이터포털)
python main.py --mode file --ext-sys DATA_GO_KR
# 또는 환경변수로
EXT_SYS=DATA_GO_KR python main.py --mode db
```

## 실행 옵션
- `--mode file` : API 데이터 파일로만 저장
- `--mode db`   : API 데이터 파일 저장 후 DB 삽입
- `--ext-sys <KEY>` : 외부 시스템 식별자 (예: `KOSIS`, `DATA_GO_KR`). 미지정 시 `EXT_SYS` 환경변수, 그래도 없으면 `KOSIS`.

### ext_sys 우선순위
```
CLI(--ext-sys)  >  env(EXT_SYS)  >  default 'KOSIS'
```
값은 항상 대문자로 정규화되어 `sys_ext_api_info.ext_sys` 와 매칭됩니다.

## 파일 저장 규칙
- 실행 위치 기준, 오늘 날짜(YYYYMMDD) 폴더 생성
- 디렉터리 패턴 (이슈 #29):
    - KOSIS (default): `kosis_data/<YYYYMMDD>/{data,meta,latest}` (기존 패턴 그대로 유지 — 후방호환)
    - 그 외 ext_sys: `ext_data/<EXT_SYS>/<YYYYMMDD>/{data,meta,latest}`
- 파일명 예시:
    - Data: `{순서}-{stat_title}-{from_year}-{to_year}_{yyyyMMddHHmmss}.json`
    - Meta: `{순서}-{stat_title}-{from_year}-{to_year}_{yyyyMMddHHmmss}.xml`
    - Latest: `{순서}-{stat_title}-{from_year}-{to_year}_{yyyyMMddHHmmss}.xml`
- 같은 데이터의 Data/Meta/Latest 파일은 순서 일치

## DB 연동 정보

### 조회 대상 테이블
- `sys_ext_api_info`: 외부 API 정보 조회
- `sys_stats_src_api_info`: 통계 소스 API 정보 조회  
- `stats_src_data_info`: 통계 소스 데이터 정보 조회

### 업데이트 대상 테이블
- `stats_kosis_origin_data`: 원본 데이터 저장
- `stats_kosis_metadata_code`: 메타데이터 저장
- `stats_*` (통합 테이블들): 통계별 통합 데이터 저장
  - 예: `stats_dis_hlth_disease_cost_sub`, `stats_dis_reg_natl_by_new` 등
- `stats_src_data_info`: 통계 소스 정보 업데이트
- `sys_data_summary_info`: 시스템 데이터 요약 정보 업데이트
- `sys_stats_src_api_info`: API 동기화 정보 업데이트
- `sys_ext_api_info`: 외부 API 동기화 정보 업데이트

### DB 처리 과정
1. **데이터 수집**: KOSIS API에서 데이터/메타 수집
2. **응답 검증**: 오류 응답(`{"err": ...}`)·빈 응답·시점(`PRD_DE`) 없는 응답이면 그 통계는 실패로 집계하고 DB 를 건드리지 않음(기존 데이터 유지)
3. **원본 저장**: `stats_kosis_origin_data` 에서 해당 통계의 기존 행을 지우고 이번 응답 저장
4. **통합 이관**: 통합 테이블에서 해당 통계의 행을 전부 지우고 이번 응답을 이관(통계별 최신 1벌 유지)
5. **메타데이터 저장**: `stats_kosis_metadata_code` 에서 해당 통계의 메타를 지우고 다시 저장
6. **정보 업데이트**: 관련 테이블들의 최신화 정보 업데이트

3~6 은 통계 1건당 하나의 트랜잭션이다. 중간에 실패하면 그 통계의 변경은 전부 되돌려지고 이전 적재분이 그대로 남는다. 이전 버전 데이터는 3~5 의 "지우고 다시 넣기"로 함께 정리되므로 별도의 정리 단계는 없다.

## 폴더/파일 구조 예시
```
02.kosisDatApiLoader/
├── main.py
├── db.py
├── db_processing.py
├── kosis_api.py
├── file_utils.py
├── config.py
├── requirements.txt
├── logs/
│   ├── 20250925.log
│   └── db_20250925.log
├── kosis_data/
│   └── 20250925/
│       ├── data/
│       ├── meta/
│       └── latest/
└── README.md
```

## 필요 패키지 설치
```bash
pip install -r requirements.txt
```

## 환경설정

환경 변수는 `.env` 파일로 관리합니다. 

```bash
cp .env.example .env
```

> `DB_URL`만 필수입니다. 나머지는 기본값이 설정되어 있어 생략 가능합니다.
### 환경변수 목록

| 변수명 | 필수 | 기본값 | 허용값 | 설명 |
|--------|:----:|--------|--------|------|
| `EXT_SYS` | — | `KOSIS` | `KOSIS` `DATA_GO_KR` ... | 수집 대상 외부 시스템 (CLI `--ext-sys` 가 우선) |
| `DB_URL` | ✅ | — | `postgresql://...` | PostgreSQL 접속 URL |
| `DB_BATCH_SIZE` | — | `100` | 정수 | DB 배치 삽입 크기 |
| `LOG_LEVEL` | — | `INFO` | `DEBUG` `INFO` `WARNING` `ERROR` | 로그 출력 레벨 |
| `PARALLEL_WORKERS_FILE` | — | `4` | 정수 | 파일 저장 병렬 워커 수 |
| `PARALLEL_WORKERS_DB` | — | `2` | 정수 | DB 삽입 병렬 워커 수 |
| `DATA_COLLECTION_SCOPE` | — | `ALL` | `ALL` `PARTIAL` | 데이터 수집 범위 |
| `COORD_GUARD` | — | `true` | `true` `false` | 이동편의 소스 적재 전 좌표 보정 (v1.25.0) |
| `KAKAO_REST_API_KEY` | — | (없음) | 카카오 REST 키 | 좌표 보정 때 주소로 좌표를 다시 찾는 데 쓴다. 없으면 맞바꾸기·비우기만 한다 |
| `KAKAO_KEY_FILE` | — | (없음) | 파일 경로 | `KAKAO_REST_API_KEY` 가 없을 때 이 파일(`KEY=값` 형식)에서 `KAKAO_REST_API_KEY` 한 줄만 읽는다. 다른 서비스와 같은 키를 쓸 때 값을 옮겨 적지 않고 한 곳에서 관리하기 위한 것 (v1.25.1) |
### 빠른 시작 예시

```env
# 최소 필수 설정 (DB_URL 은 반드시 입력)
DB_URL=postgresql://myuser:mypassword@localhost:5432/iitp_dabt

# 성능 튜닝 (선택)
PARALLEL_WORKERS_FILE=8
PARALLEL_WORKERS_DB=4
DB_BATCH_SIZE=200
```

> **주의**: `DB_URL` 미설정 시 임포트 단계에서 `create_engine()` 호출로 비정상 종료됩니다 (이슈 #17 참조).

## 주요 유의사항
- **트랜잭션 처리**: 통계 단위 커밋/롤백 (오류 발생 통계만 개별 롤백·실패 집계). 수집 또는 적재에 실패한 통계가 있으면 시스템 동기화 시각(`sys_ext_api_info.latest_sync_time`) 갱신을 보류하고 종료코드 2로 종료. 나머지 통계는 계속 진행
- **데이터 중복 방지**: 통계(`src_data_id`) 단위로 기존 행을 전부 삭제한 뒤 이번 응답을 삽입 — 같은 날 재실행·다른 날 재실행 모두 통합 테이블에는 응답과 같은 수의 행만 남음
- **과거 데이터 관리**: 통합 테이블은 통계별 최신 1벌만 보관(갱신일이 바뀌면 이전 판은 교체됨)
- **응답 검증**: KOSIS 오류 응답·빈 응답은 적재하지 않고 실패로 집계. 사유는 `logs/run_summary.log` 의 `error=` 에 `collect_fail:<통계표ID>(사유)` / `db_fail:<통계표ID>(사유)` 로 남음
- **KOSIS 배치 종료 코드**: `0` 전체 성공 / `2` 부분 완료(일부 통계 실패) / `1` 치명적 오류
  - 원천(KOSIS)이 오류를 돌려주는 통계가 하나라도 있으면 그 통계만 실패로 집계되고 나머지는 정상 적재되며, 종료 코드는 `2` 가 됩니다. 원천 쪽에서 해당 통계가 정상화될 때까지 매 실행이 `2` 로 끝나므로, 스케줄러 알림은 종료 코드와 함께 `logs/run_summary.log` 의 실패 통계표 ID·사유를 확인해 판단합니다.
  - 대상 통계가 1건 이상인데 수집에 성공한 통계가 0건이면(인증키 만료, 원천 전체 장애, 네트워크 단절 등) 부분 완료가 아니라 `1` 로 끝납니다. 이때 DB 는 변경되지 않습니다.
  - 수집 실패 사유에는 HTTP 상태 코드 또는 예외 종류가 남습니다(예: `KOSIS API 처리 중단(latest): HTTP 503`). 요청 URL 과 인증키는 남기지 않습니다.
- **갱신일 확인**: latest 응답에서 갱신일(`SendDe`)을 얻지 못한 통계는 적재하지 않고 실패로 집계(`갱신일을 확인하지 못함`). 기존 데이터는 그대로 유지
- **좌표 보정의 주소 재검색은 건물·지번 단위만 (v1.26.1)**: 적재 전 좌표 보정(`coord_guard`)이 주소로 좌표를 다시 찾을 때 카카오 응답이 건물(`ROAD_ADDR`)·지번(`REGION_ADDR`) 단위일 때만 씁니다. 도로명이나 시·구 이름만 맞는 결과(도로·구역 중심점)는 못 찾은 것으로 보고 비우며, 이때 기존 좌표는 적재 SQL 의 COALESCE 로 그대로 남습니다. v1.25.x~v1.26.0 은 건물번호를 뗀 재시도에서 도로·구 중심점을 받아 넣을 수 있었습니다
- **숫자가 아닌 수치는 0 으로 바꾸지 않음 (v1.26.0)**: 숫자형 `dt` 통합 테이블에 원천 수치(`DT`)가 숫자가 아닌 값(예: `-`, `x`, `…`, 빈 값)으로 오면 `dt` 는 비우고(NULL) 원래 표기를 `dt_symbol` 에 넣습니다(빈 값은 `''`). v1.25.x 까지는 `-`·빈 값을 0 으로 넣어 "0%" 와 "해당 없음" 이 구분되지 않았고, 그 밖의 기호가 오면 그 통계 적재가 실패했습니다. 01-IITP-DABT-Database v1.19.0(`kosis_dt_symbol_v1190.sql` — `dt_symbol` 칸·CHECK)을 먼저 적용해야 합니다. 이미 0 으로 들어간 행은 반영 뒤 배치를 한 번 돌리면 원본에서 다시 옮겨져 고쳐집니다. 문자형 `dt` 인 `stats_dis_hlth_disease_cost_sub` 는 지금처럼 원천 값을 그대로 옮깁니다
- **연 단위 시점만 이관**: 통합 테이블의 `prd_de` 는 정수 컬럼이라 숫자로만 된 시점(`PRD_DE`, 예: `2023`)의 행만 이관됩니다. 숫자가 아닌 시점(예: `2023Q1`)의 행은 원본 테이블(`stats_kosis_origin_data`)에만 남고 통합 테이블에는 들어가지 않으며, 숫자 시점 행이 하나도 없는 응답은 적재하지 않고 실패로 집계합니다
- **에러 처리**: 필수 테이블 누락 시 프로그램 중단
- **로그 관리**: 실행 로그는 `logs/` 폴더에 날짜별 저장

## 공중화장실 적재 (경기데이터드림 `GG_TOILET`, 2026-09-05)

행안부 전국표준데이터가 2025년 2월부터 좌표를 빼면서 `poi_public_toilet_info` 의 안양 좌표 보유율이 17%였다.
경기데이터드림 `Publtolt` API(호출 제한 없음, 좌표 제공)로 대체한다. 인증키는 경기데이터드림에서 따로 발급한다.

```bash
python main.py --mode file --ext-sys GG_TOILET   # ext_data/GG_TOILET/<날짜>/rows.json 만 저장
python main.py --mode db   --ext-sys GG_TOILET   # (이름+주소) 매칭 동기화
```

- 이 테이블엔 원천 고유키가 없어 **(이름+주소) 로 기존 행을 찾아 제자리 갱신(id 보존)·미매칭 신규 INSERT·원천에서 사라진 행 논리삭제**를 한 트랜잭션에서 처리한다. 대상 지역은 `GG_TOILET_ADDR_FILTER`(기본 `경기도 안양시`) 로 정한다. 수집 0건이면 무동작, 기존 활성 행의 70% 미만이면 중단
- 원천에 없는 개방시간 상세(`open_time_detail`)는 매칭된 기존 행의 값을 유지한다
- 필드 대응 근거·한계는 `docs/poi_public_toilet_info_안양_갱신_GG_TOILET_2026-09-05.md`

## 경기 장애인복지시설 적재 (경기데이터드림 `GG_WELFARE`, v1.21.0)

경기데이터드림(제공: 경기도장애인복지종합지원센터) 장애인복지시설 5종을 `poi_welfare_facility` 한 표에 담는다(종류 칸 `facility_type`).
먼저 01 v1.14.0(`local_stats_welfare_v1140.sql`)을 적용한다. 인증키는 `GG_CULTURE` 와 같은 경기데이터드림 키(01 마이그레이션이 복사).

| 종류 | 서비스 | 건수(2026-10) | 담는 값 |
|---|---|---|---|
| `residence` 장애유형별 거주시설 | `Ggobstcltyperesidnc` | 88 | 장애유형(`sub_type`)·입소 정원/현원·종사자 정원/현원·설치신고일·법인 |
| `short_residence` 단기거주시설 | `Ggdspsnshtpedresidnc` | 29 | 입소·종사자 정원/현원·설치신고일·법인 |
| `protect_workshop` 보호작업장 | `Ggdspsnprotectwrkshp` | 158 | 근로장애인 정원/현원(`capacity_cnt`/`current_cnt`)·종사자·설치신고일·법인 |
| `il_center` 중증장애인자립생활지원센터 | `Ggsersillnsdspsncenter` | 61 | 위치·연락처 |
| `support_center` 장애인 관련 시설 | `Ggdspsnrelatefaclt` | 28 | 기관 구분(`sub_type` — 가족지원·인권·발달장애인지원·권익옹호)·위치·연락처 |

```bash
python main.py --mode file --ext-sys GG_WELFARE   # ext_data/GG_WELFARE/<날짜>/rows.json 만 저장
python main.py --mode db   --ext-sys GG_WELFARE
# crontab 예시 — 매월 2일 04:25 (원천 갱신은 연 1회)
25 4 2 * * cd <PROJECT_DIR> && .venv/bin/python main.py --mode db --ext-sys GG_WELFARE >> logs/cron.log 2>&1
```

- 동기화 규칙은 `GG_CULTURE`(문화·체육 시설)와 같다: (이름+주소) 매칭 갱신 → 논리삭제 행 되살림 → 이름만 같은 1:1 짝은 주소 변경 → 신규 / 사라진 행 논리삭제. 종류별 트랜잭션, 한 종류 실패는 그 종류만 건너뛰고 부분 완료(종료코드 2)
- 급감 방어: 지워질 시설이 max(3곳, 기존 30%)를 넘으면 그 종류 중단 → 확인 뒤 `GG_WELFARE_ACCEPT_DROP=<종류>` 로 수동 실행
- 같은 종류 안에서 (이름, 주소)가 같은 행은 첫 행만 쓴다(2026-10 원천에 거주시설 1곳이 현원만 다르게 두 번 실림)
- 홈페이지 자리표시자 `www.` 는 빈 값, 정원·현원은 정수(음수·숫자 아님은 빈 값)
- 쪽 크기·쪽 수 상한: `GG_WELFARE_PAGE_SIZE`(기본 1000)·`GG_WELFARE_MAX_PAGES`(기본 20)

## 경기 읍면동 등록장애인 적재 (경기데이터드림 `GG_DIS_REG`, v1.21.0)

「경기도 내 등록장애인 집계현황(읍면동별·유형별·정도별)」(`GGREDISPERST`)을 `stats_gg_dis_reg_emd` 에 적재한다.
**시군마다 원천 기준일(`DATA_COLCT_DE`)이 다르다**(2026-10 기준 2021-06 ~ 2026-05). 그래서 시군별 기준일을 판으로 보고 쌓는다.

```bash
python main.py --mode file --ext-sys GG_DIS_REG
python main.py --mode db   --ext-sys GG_DIS_REG
# crontab 예시 — 매월 2일 04:30 (시군이 수시로 새 기준일 자료를 올린다)
30 4 2 * * cd <PROJECT_DIR> && .venv/bin/python main.py --mode db --ext-sys GG_DIS_REG >> logs/cron.log 2>&1
```

- 정제: 합계 행(유형 `소계`·`전체`·`합계`, 읍면동 `전체`)은 적재하지 않는다(합산이 두 배가 된다). 장애유형 `장루.요루`·`장루, 요루` → `장루·요루`. 구 칸에 시군명이 온 행은 구 없음. 인원은 정수, 빈 값은 그대로 빈 값
- 같은 (시군, 구, 읍면동, 유형, 기준일)이 여러 행이면 값을 더해 한 행으로 만든다(2026-10 원천에 수원 정자1동·영통3동 등 38곳 — 서로 다른 동이 같은 이름으로 실린 것으로 보여, 버리면 시군·구 합계가 줄어든다). 경고 로그에 예시를 남긴다
- 적재: (시군, 기준일) 판마다 트랜잭션. 같은 판의 행만 지우고 다시 넣고 **다른 기준일의 판은 남긴다**. 원천에서 빠진 시군의 지난 판도 그대로 둔다. 최신 판만 보려면 뷰 `v_stats_gg_dis_reg_emd_latest`
- 급감 방어: 새 판 행 수가 비교 대상(같은 판을 다시 넣으면 그 판, 아니면 그 시군의 직전 판)의 50% 미만이면 그 시군 중단 → 확인 뒤 `GG_DIS_REG_ACCEPT_DROP=<시군명>`(또는 `ALL`)
- 쪽 크기·쪽 수 상한: `GG_DIS_REG_PAGE_SIZE`(기본 1000)·`GG_DIS_REG_MAX_PAGES`(기본 40)
- 시군 비교·경기 합계에는 시군별 기준일을 반드시 함께 보인다. 같은 기준일로 시군을 비교할 때는 KOSIS `DT_11761_N009`(시군구별 장애정도별 성별, `stats_dis_reg_sgg_by_sev_gen`)를 쓴다 — KOSIS 수집 배치가 함께 적재한다(01 v1.14.0 이 수집 정보 행을 등록)

## 공개 데이터 요약표 기준일 갱신 (v1.21.0)

06 플랫폼 데이터 목록·상세의 원천 갱신일은 `sys_data_summary_info.src_latest_chn_dt` 를 보여 준다. KOSIS·`ODCLOUD_EMP` 는 각 적재기가 갱신해 왔고,
이동편의·시설 수집 작업은 갱신하는 경로가 없었다. 이제 행 단위 수집 작업(`--ext-sys` 이동편의·시설 작업)이 **실패 없이 끝나면** 동기화 시각과 함께
요약표의 원천 기준일·확인일(`sys_data_ref_dt`)을 갱신한다(`db_mobility.SUMMARY_REFRESH`).

| 작업 | 요약표 행(`sys_tbl_id`) | 원천 기준일 |
|---|---|---|
| `GBIS` · `GBIS_LOWFLOOR` | `tran_bus_route_info` | 활성 행 `base_dt`·`low_bus_base_dt` 중 늦은 값의 최댓값 |
| `KORAIL_CONV` | `poi_station_access_status` | 활성 행 `base_dt` 최댓값 |
| `KOWSI_FACL` | `poi_facility_accessibility` | 활성 행 `base_dt` 최댓값 |
| `TOUR_BF_API` | `poi_tour_bf_facility` | 활성 행 `base_dt` 최댓값 |
| `GG_TOILET` | `poi_public_toilet_info` | 활성 행 `base_dt` 최댓값 |
| `GG_DIS_REG` | `stats_gg_dis_reg_emd` | `base_dt` 최댓값 |
| `GG_CULTURE` · `GG_WELFARE` | `poi_culture_sports_facility` · `poi_welfare_facility` | 원천이 기준일을 주지 않아 대조 확인한 날(실행일) |

- 원천 기준일은 적재된 행에서 다시 구해 덮어쓴다. 버스 표는 두 작업이 같은 식(`base_dt`·`low_bus_base_dt` 중 늦은 값의 최댓값)을 써서 어느 쪽이 늦게 돌아도 같은 값이 된다
- 요약표에 행이 없으면(01 v1.14.0 미적용 등) 경고만 남기고, 갱신 실패가 수집 결과를 실패로 만들지 않는다
- 일부 실패(부분 완료)한 실행은 갱신하지 않는다(동기화 시각과 같은 규칙)

## 보조기기 수리 서비스센터 적재 (경기데이터드림 `GG_ASSIST_REPAIR`, v1.15.0)

원천은 경기데이터드림 「경기도_시군별 보조기기 수리 서비스센터 현황」(제공: 경기도장애인복지종합지원센터(누림센터))이다.
**OpenAPI 가 아니라 파일로 제공되고 갱신 주기가 연 1회**라, KRNA_STN 과 같이 배치 등록 없이 갱신 시 수동 재실행한다.

```bash
python scripts/load_gg_assist_repair_csv.py --csv data/gg_assist_repair_20260619.csv --base-dt 2026-06-19
python scripts/load_gg_assist_repair_csv.py --csv <파일> --dry-run      # 파싱 결과만 확인
python scripts/load_gg_assist_repair_csv.py --csv <파일> --region ""     # 전 시군 적재
```

- 적재 대상: `poi_emergency_support` (`support_type='repair'`)
- 기본 범위는 안양 생활권(안양·도 단위 광역 센터·군포·의왕·과천·광명·안산). `--region` 으로 조정한다
- 원천에 **운영시간 항목이 없다.** 야간 대응 가능 여부 판단에 필요한 값이므로 추정치를 넣지 않고 비워 둔다
- 전화 `000-000-0000`, 홈페이지 `www.` 는 자리표시자라 빈 값으로 적재한다

## 저상버스 운행 노선 적재 (경기버스정보 `GBIS_LOWFLOOR`, v1.13.0)

GBIS 정적 노선 API(`getBusRouteInfoItemv2`)에는 저상버스 항목이 없어 `tran_bus_route_info.low_bus_yn` 이 비어 있었다.
경기버스정보 저상버스 노선현황 페이지(`lowfloorBus.action?cmd=lowfloorAuto`, "어제 기준" 집계)는 경기도 전 노선의
저상 운행 목록을 한 페이지에 주고, 노선번호 셀에 GBIS `routeId` 가 함께 있다. 인증키는 필요 없다.

```bash
python main.py --mode file --ext-sys GBIS_LOWFLOOR   # ext_data/GBIS_LOWFLOOR/<날짜>/rows.json 만 저장
python main.py --mode db   --ext-sys GBIS_LOWFLOOR   # low_bus_yn / low_bus_base_dt 갱신
```

- 매칭은 **routeId** 로 한다. 같은 노선번호가 여러 운수사에 있어(5번 삼영운수/안양-편안운수, 6번 삼영운수/안양-학운교통, 9번 안양-신안운수/삼영운수) 번호 매칭은 쓰지 않는다. 노선번호·기점·종점·운행시간대·배차간격·운수사는 원본 보존용
- 표에 있는 노선 `Y`, 경기도 관할(`admin_name`) 노선 중 표에 없는 노선 `N`, `low_bus_base_dt` = 수집일 전일. 페이지를 못 읽거나 행이 0건이면 기존 값을 건드리지 않는다
- 운행시간대·배차가 비어 있는 행(주말만 운행하는 노선 등)은 해당 요일만 `null` 로 둔다
- 표는 어제 기준이므로 **매일 1회** 실행한다. 실시간 차량 단위 저상 여부(lowPlate)는 경로 서비스가 직접 조회한다

```bash
# crontab 예시 — 매일 04:30
30 4 * * * cd <PROJECT_DIR> && EXT_SYS=GBIS_LOWFLOOR <PROJECT_DIR>/scripts/run_collect.sh >> <PROJECT_DIR>/logs/cron.log 2>&1
```

## 건물 편의시설 플래그 백필 (`KOWSI_FACL`, v1.12.0)

01 v1.4.0 에서 `poi_facility_accessibility` 에 `guide_facility_yn`·`accessible_room_yn` 이 추가됐다. 이미 저장된 기구표 원문(`eval_info_raw`)을 수집기와 같은 파서로 다시 읽어 두 컬럼만 채운다.

```bash
python scripts/backfill_facility_eval_flags.py --dry-run   # 건수만
python scripts/backfill_facility_eval_flags.py             # 500건 단위 커밋, 재실행 안전
```

- `accessible_room_yn` 은 항목이 있을 때만 `Y`, 없으면 `N` 이 아니라 NULL — 숙박시설이 아닌 청사·어린이집을 "객실 미설치"로 기록하지 않기 위해서다. 안양 실측: `Y` 3건(기숙사 2·일반숙박시설 1)
- 기구표 미작성(더미 응답)은 두 컬럼 모두 NULL 로 남는다

## 역사 설비 CSV 적재 (국가철도공단, v1.10.0)

공공데이터포털에서 받은 파일(cp949)을 그대로 넣는다. 파일명은 자유 — 종류는 헤더로 판별한다.
화장실·장애인화장실은 헤더가 같으므로 파일명에 `장애인` 이 있거나 `--disabled` 를 주면 `disabled_yn='Y'` 로 적재한다.
이격거리 파일은 출입문 단위 원자료를 승강장 단위(min/max/avg/출입문 수)로 요약해 `poi_station_platform` 에 붙인다.

```bash
python scripts/load_krna_station_csv.py --dir ext_data/krna_20260902 --base-dt 2025-06-30
python scripts/load_krna_station_csv.py --csv 국가철도공단_수도권1호선_엘리베이터_20250630.csv --dry-run
```

| 파일(포털 ID) | 대상 테이블 | 적재 방식 |
|---|---|---|
| 수도권1/4호선_엘리베이터 (15041389 / 15041392) | `poi_station_elevator_unit` | 선명 단위 전체 교체 |
| 수도권1/4호선_화장실 (15041254 / 15041257) · 장애인화장실 (15041222 / 15041225) | `poi_station_toilet_unit` | 선명·disabled_yn 단위 전체 교체 |
| 수도권1/4호선_승강장_정보 (15041192 / 15041194) | `poi_station_platform` | UPSERT (line, stn, platform_no) |
| 수도권1/4호선_승강장이격거리 (15041514 / 15041517) | `poi_station_platform` gap_* | 승강장 단위 요약 UPDATE |

## 장애인 고용 파일데이터 적재 (공공데이터포털 `ODCLOUD_EMP`, v1.19.0 · 판 보존 v1.20.0 · 지난 판 별칭 v1.20.1)

공공데이터포털 파일데이터 14종을 포털의 자동 변환 OpenAPI(odcloud)로 수집해 `emp_dis_*` 표를 판(edition) 단위로 갱신한다.
인증키는 공공데이터포털 일반 인증키(다른 data.go.kr 소스와 같은 키, 데이터셋별 활용신청 필요)이며 01 v1.11.0 마이그레이션이
기존 행에서 복사해 `sys_ext_api_info` 에 넣는다. 먼저 01 v1.11.0(`emp_odcloud_collect_v1110.sql`)과 v1.12.0(`emp_src_base_dt_v1120.sql` —
행마다 판 기준일 칸 `src_base_dt`)을 적용해야 한다. v1.12.0 이 없으면 표 정의 검사에서 그 표가 실패한다.

```bash
python main.py --mode file --ext-sys ODCLOUD_EMP   # 수집·칸 검사·변환 + "무엇이 바뀔지" 계산만(DB 쓰기 없음)
python main.py --mode db   --ext-sys ODCLOUD_EMP   # 판이 바뀐 표만 적재
```

동작
- 판 고르기: 명세(`https://infuser.odcloud.kr/oas/docs?namespace={데이터ID}/v1`)의 판 목록에서 이름 끝 `_YYYYMMDD`(기준일)가 가장 늦은 판. 옛 판의 `_MM/DD/YYYY`, `(YYYY년)`·`(YYYY년도)`(→ 그해 12-31) 표기도 기준일로 읽는다. 기록된 판(`sys_stats_src_api_info.api_data_url`)과 같으면 건너뛴다
- 수집: 1,000행씩 받아 받은 행 수가 응답의 `totalCount` 와 같은지 확인. 원본은 `ext_data/ODCLOUD_EMP/<날짜>/<표>_<기준일>.json` 에 남긴다
- 칸 검사: `collectors/odcloud_emp.py` 의 대응표(`DATASETS`)로 원천 칸(한글) → 표 칸을 맞춘다. 판마다 바뀐 칸 이름은 대응표에 함께 적는다. 필수 칸이 없거나 **대응표에 없는 칸이 나오면 그 표는 실패**(새 정보를 말없이 버리지 않는다)
- 값 변환: 날짜(여러 형식)·숫자(쉼표, `12.0`)·O/X → 참/거짓·빈 값 → NULL. NOT NULL 칸에서 변환이 안 되면 그 표 실패
- 판 보존: 모든 행에 그 행을 넣은 판의 기준일(`src_base_dt`)을 적는다. 연도 없는 표는 **같은 판의 행만** 지우고 넣어 지난 판이 남고, 연도 표는 판에 실린 연도만 바꾼다(연도마다 어느 판에서 왔는지 남는다). 판을 모르는 옛 행(`src_base_dt` NULL)은 지우지 않는다
- 적재: 표 1개 = 트랜잭션 1개. 적재 후 `sys_stats_src_api_info`(판·시각), `sys_data_summary_info`(`src_latest_chn_dt` = 기준일, `sys_data_ref_dt` = 적재일)를 같은 트랜잭션에서 갱신
- 급감 방어: 새 행이 비교 대상의 50% 미만이면 그 표 중단 → 확인 뒤 `ODCLOUD_EMP_ACCEPT_DROP=<표>` 로 수동 실행. 비교 대상은 연도 없는 표는 직전 판(같은 판을 다시 넣으면 그 판), 연도 표는 판에 실린 연도의 기존 행(합계·연도마다)
- 격리: 한 표의 실패는 그 표만 건너뛰고 부분 완료(종료코드 2)·알림. 전체 동기화 시각(`sys_ext_api_info.latest_sync_time`)은 실패가 없을 때만 갱신

| 표 | 데이터 ID | 적재 방식 |
|---|---|---|
| `emp_dis_jobseeker_status` 구직자 현황 | 15014774 | 판 단위 교체 (희망임금 `(시급)10030` → 임금형태·금액 두 칸, `()0` 미기재는 NULL) |
| `emp_dis_job_posting` 구인 정보 | 3072637 | 판 단위 교체 |
| `emp_dis_center_usage` 발달장애인훈련센터 이용 | 15118552 | 판 단위 교체 (훈련과정명은 표에 칸이 없어 센터당 1행일 때만 적재) |
| `emp_dis_obligation_status` 고용의무 현황 | 15014785 | 판 단위 교체 |
| `emp_dis_consulting_his` 고용컨설팅 | 15014777 | 판 단위 교체 |
| `emp_dis_burden_workplace` 연계고용사업장 | 15067959 | 연도별 교체 (원천 `연도`) |
| `emp_dis_regional_status` 지역별 고용 현황 | 15080750 | 연도별 교체 (원천에 연도 칸이 없어 **판 기준일의 연도**) |
| `emp_dis_staff_train_crs` 전문인력 양성교육 | 15004132 | 판 단위 교체 |
| `emp_dis_dev_support_org` 발달장애인 지원기관 | 15072489 | 판 단위 교체 (`최중증 통합돌봄` → `severe_integrated_care`, 01 v1.11.0) |
| `emp_dis_startup_lecture` 창업넷 일반강좌 | 15035266 | 연도별 교체 (원천 `교육년도`, 누적) |
| `emp_dis_std_workplace` 표준사업장 | 3033670 | 판 단위 교체 |
| `emp_dis_emp_incentive` 신규고용장려금 | 15121124 | 판 단위 교체 |
| `emp_dis_obligation_by_indust` 산업별 의무고용 | 15131080 | 연도별 교체 (원천 `해당연도`) |
| `emp_dis_obligation_fulfillment` 의무고용 이행 사업체 | 15028087 | 연도별 교체 (원천 `연도`, 누적) |

`emp_dis_obligation_by_type`(15074236)은 2023-12-31 판 1회로 끝난 데이터라 수집하지 않는다.
판 단위 교체 표는 같은 판 기준일(`src_base_dt`)의 행만 지우고 다시 넣는다(지난 판은 그대로 남는다 — 최신 판만 보려면 `src_base_dt` 가 가장 늦은 행으로 거른다).
연도별 교체 표는 새 판에 들어 있는 연도의 행만 지우고 다시 넣는다(판에 없는 옛 연도는 그대로 남는다).

수동 실행 옵션 — `.env` 에 넣지 말고 명령줄에만 붙인다.

| 환경변수 | 뜻 |
|---|---|
| `ODCLOUD_EMP_ONLY=<표>[,<표>]` | 이 표들만 실행. 일부 실행이라 알림·전체 동기화 시각 갱신 없음 |
| `ODCLOUD_EMP_FORCE=<표>[,..]` 또는 `ALL` | 판이 그대로여도 다시 적재 |
| `ODCLOUD_EMP_ACCEPT_DROP=<표>[,..]` 또는 `ALL` | 행 수 급감(50% 미만) 방어를 이번만 허용 |
| `ODCLOUD_EMP_EDITION=<표>:<uddi>[,..]` | 최신 판 대신 지정한 판 적재(지난 판·빠진 연도 보충, 한 번 실행에 표마다 판 1개). 기록된 기준일보다 이른 판이면 추적 행은 그대로 둔다. 연도 없는 표는 그 판의 행만 넣고(급감 방어는 그대로 — 비교 대상은 같은 기준일 행, 없으면 그보다 이른 판 중 가장 늦은 판), 연도 표는 표에 없는 연도만 넣는다(이미 있는 연도는 건너뜀) |
| `ODCLOUD_EMP_PAGE_SIZE` (기본 1000) · `ODCLOUD_EMP_MAX_PAGES` (기본 200) | 쪽 크기·쪽 수 상한 |

```bash
# 예) 지역별 고용 현황 2024년분(_20241231 판) 보충 — 연도 없는 표의 지난 판도 같은 방법으로 넣는다
ODCLOUD_EMP_ONLY=emp_dis_regional_status ODCLOUD_EMP_EDITION=emp_dis_regional_status:uddi:<판 uddi> \
  python main.py --mode db --ext-sys ODCLOUD_EMP

# crontab 예시 — 매월 3일 04:40 (원천 갱신은 연 1~2회, 판이 그대로면 명세 14회 조회로 끝난다)
40 4 3 * * cd <PROJECT_DIR> && .venv/bin/python main.py --mode db --ext-sys ODCLOUD_EMP >> logs/cron.log 2>&1
```

## 장애인 파일데이터 적재 (공공데이터포털 `ODCLOUD_DIS`, v1.22.0)

1차년도(2024)에 공공데이터포털에서 파일로 받아 두고 DB 에 없던 장애인 관련 자료 22종을, 같은 원천의 최신 판으로 매월 수집한다.
원천·명세·판 고르기·칸 검사·값 변환은 위 「장애인 고용 파일데이터 적재」와 같다(`collectors/odcloud_emp.py` 의 부품 재사용).
**공공데이터포털 파일데이터 OpenAPI 는 데이터셋마다 활용신청이 있어야 응답한다** — 안 된 데이터셋은 `failed status=401` 로 그것만 실패하고 나머지는 계속한다(알림 메일에 활용신청 안내).

```bash
python main.py --mode file --ext-sys ODCLOUD_DIS   # 수집·칸 검사·변환 + "무엇이 바뀔지" 계산만(DB 쓰기 없음)
python main.py --mode db   --ext-sys ODCLOUD_DIS   # 판이 바뀐 데이터셋만 적재
```

| 묶음 | 표 | 적재 방식 |
|---|---|---|
| 고용 기록·실적 11종 | `emp_dis_employment_info`(15088956) · `emp_dis_work_support_cost`(3072377) · `emp_dis_placement_subsidy`(15014780) · `emp_dis_vehicle_support`(15053954) · `emp_dis_loan_support`(3072380) · `emp_dis_levy_report`(3072370) · `emp_dis_incentive_company`(15054713) · `emp_dis_noncompliance_list`(15014779) | 판 보존 — 같은 판(`src_base_dt`)의 행만 교체, 읽을 때 최신 판으로 거른다 |
| | `emp_dis_supported_emp`(15046221, 계획년도) · `emp_dis_counselor_obligation`(15119194, 기준연도) · `emp_dis_job_program_edu`(15137610, 교육연도) | 판에 실린 연도의 행만 교체 |
| 시도별 복지 통계 3종 | `stats_dis_alone_service_sido`(15127844) · `stats_dis_allowance_sido`(15001632) · `stats_dis_pension_sido`(15044286) | 연도별 교체, (연도, 시도) 겹치면 실패 |
| BF 인증 시설 | `poi_bf_certification`(15014781) | 최신 판으로 표 교체 |
| 지원기관 목록 7종 | `poi_dis_support_org` — `org_type` = `workaid_edu`(15118857) · `aware_instructor`(15104256) · `aware_edu`(15037836) · `job_program`(3051090) · `voc_rehab`(3051092) · `job_center`(15066368) · `lifelong_edu`(3057850) | 종류별로 최신 판 교체. 공통 칸(이름·구분·시도·시군구·주소·전화·홈페이지) 밖의 원천 칸은 `detail` JSON 에 원천 칸 이름 그대로 |

- 판 추적 키(`sys_stats_src_api_info.stat_tbl_id`)는 표 이름, 지원기관 목록은 `poi_dis_support_org:<종류>`
- `detail` 로 담기로 한 칸은 판에 없어도 실패하지 않는다. 대응표·`detail` 어디에도 없는 새 칸이 생기면 고용 수집기처럼 그 데이터셋만 실패시킨다
- 급감 방어: 새 행이 비교 대상(직전 판·같은 연도·기존 목록)의 50% 미만이면 그 데이터셋 중단 → 확인 뒤 `ODCLOUD_DIS_ACCEPT_DROP=<키>` 로 수동 실행
- 원본 보존: `ext_data/ODCLOUD_DIS/<날짜>/<키>_<기준일>.json` (`:` 는 `__`)
- 공개 데이터 요약표(`sys_data_summary_info`) 행이 없는 표는 요약표를 건드리지 않는다(06 플랫폼·OPEN API 노출 전). 행이 생기면 기준일·적재일을 갱신한다

| 환경변수(명령줄에만) | 동작 |
|---|---|
| `ODCLOUD_DIS_ONLY=<키>[,<키>]` | 이 데이터셋만 실행. 일부 실행이라 알림·전체 동기화 시각 갱신 없음 |
| `ODCLOUD_DIS_FORCE=<키>[,..]` 또는 `ALL` | 판이 그대로여도 다시 적재 |
| `ODCLOUD_DIS_ACCEPT_DROP=<키>[,..]` 또는 `ALL` | 행 수 급감 방어를 이번만 허용 |
| `ODCLOUD_DIS_API_KEY` | DB(`sys_ext_api_info`)에 키가 없을 때 쓰는 공공데이터포털 키 (쪽 크기·상한은 `ODCLOUD_EMP_PAGE_SIZE`·`ODCLOUD_EMP_MAX_PAGES` 를 함께 쓴다) |

```bash
# crontab 예시 — 매월 3일 05:00 (고용 14종 04:40 뒤)
0 5 3 * * cd <PROJECT_DIR> && .venv/bin/python main.py --mode db --ext-sys ODCLOUD_DIS >> logs/cron.log 2>&1
```

## 교통약자이동지원센터 적재 (표준데이터 `STD_CALLTAXI`, v1.23.0)

공공데이터포털 표준데이터 「전국교통약자이동지원센터정보표준데이터」(15028207)를 OpenAPI 로 받아 `poi_emergency_support` 에
`support_type='calltaxi'`, `source='STD_CALLTAXI'` 로 적재한다. 활용신청이 필요하고, 키는 같은 포털 키(`sys_ext_api_info` 의
`STD_CALLTAXI` 행, 없으면 `STD_CALLTAXI_API_KEY`·`DATA_GO_KR_API_KEY`)를 쓴다.

```bash
python main.py --mode file --ext-sys STD_CALLTAXI   # 수집·변환 결과만 ext_data/STD_CALLTAXI/<날짜>/ 에 저장
python main.py --mode db   --ext-sys STD_CALLTAXI   # 적재
```

| 표 칸 | 원천 칸 |
|---|---|
| `name` · `addr_road` · `addr_jibun` · `latitude` · `longitude` | 센터명 · 소재지도로명주소 · 소재지지번주소 · 위도 · 경도 |
| `sido_code` · `sgg_name` | 주소 첫 단어 → 공통코드 `sido_code`(코드에 없는 시도명은 NULL + 경고) · 제공기관명의 시군구(없으면 주소) |
| `tel` · `homepage` | 접수 전화 · 인터넷 접수 주소(주소 모양일 때만) |
| `open_hours` | 접수·운행 시각 평일/주말 (`00:00~23:59` 는 24시간, `00:00~00:00` 은 적지 않음) |
| `note` | 차량 대수(슬로프·리프트·차종) · 사전예약 · 관내/관외 운행 지역 · 요금 · 앱 · 운영기관 · 이용대상 · 이용제한 (1,000자) |
| `base_dt` | 데이터기준일자 |

- 같은 센터(이름+도로명주소)가 두 번 실리면 데이터기준일자가 늦은 행만 남긴다
- 동기화: 이 원천이 넣은 행 중 이번에 없는 센터는 논리삭제. 다른 원천(수기 확인 `MANUAL` 등)의 활성 행과 도로명주소가 같은 센터는 넣지 않는다(수기 행 우선)
- 급감 방어: 논리삭제 예정이 기존의 30%(최소 5곳)를 넘으면 아무것도 바꾸지 않고 중단 → 확인 뒤 `STD_CALLTAXI_ACCEPT_DROP=STD_CALLTAXI` 로 수동 실행
- 원천 0건·응답 건수 불일치·오류 코드(`resultCode` ≠ 00)는 실패로 끝나고 기존 목록을 유지한다
- 실패 없이 끝나면 공개 데이터 요약표(`poi_emergency_support` 행)의 원천 기준일을 표 전체(충전기·수리센터·콜택시) 활성 행의 최신 기준일로 갱신한다(v1.23.1)

```bash
# crontab 예시 — 매월 3일 05:10 (원천 갱신은 수시, 센터 목록이라 월 1회면 충분)
10 5 3 * * cd <PROJECT_DIR> && .venv/bin/python main.py --mode db --ext-sys STD_CALLTAXI >> logs/cron.log 2>&1
```

## 적재 전 좌표 보정 (v1.25.0)

이동편의 소스(`mobility_pipeline`, 경기데이터드림·공공데이터포털·GBIS 등)는 원천 응답을 `ext_data/<EXT_SYS>/<날짜>/rows.json` 에 보존한 뒤, DB 에 넣기 전에 행마다 좌표를 본다(`coord_guard.py`).

| 순서 | 상태 | 처리 |
|---|---|---|
| 1 | 국내 범위 안(위도 33~39, 경도 124~132) | 그대로 |
| 2 | 위도·경도를 맞바꾸면 범위 안 | 맞바꿈 |
| 3 | 그 밖(0,0·자릿수 오기·다른 좌표계 값 등) | 행의 주소로 다시 찾음(`KAKAO_REST_API_KEY` 또는 `KAKAO_KEY_FILE` 이 있을 때) |
| 4 | 다시 찾지 못함 | 위도·경도를 비움(NULL) — 틀린 위치를 지도·경로 안내에 내보내지 않는다 |

- 위도·경도가 둘 다 비어 있는 행은 건드리지 않는다.
- 건물 편의시설(`KOWSI_FACL`)은 좌표를 "새 값이 NULL 이면 기존 값 유지"로 갱신한다. 원천이 0,0 을 보내 비운 경우에도 이전에 확인·보정해 둔 좌표가 남는다.
- 보정 건수는 실행 기록에 `| coord=swap1/geo3/null2/ok1640` 처럼 남는다(보정이 있을 때만). 고친 행 일부(이름·원래 좌표·결과)는 로그에 경고로 찍힌다.
- 끄려면 `COORD_GUARD=false`.

## 스케줄러 실행 (정기 수집)

정기 수집은 OS 스케줄러(cron)로 `scripts/run_collect.sh` 를 호출합니다. 래퍼는 단일 인스턴스(flock)를 보장하고, 프로젝트 루트를 자동 탐지하며, `.venv` 가 있으면 활성화한 뒤 `python main.py --mode db` 를 실행합니다.

```bash
# crontab 예시 — 매월 3일/18일 03:00 (시스템 타임존 기준)
0 3 3,18 * * <PROJECT_DIR>/scripts/run_collect.sh >> <PROJECT_DIR>/logs/cron.log 2>&1
```

- 종료 코드: `0` 성공 / `2` 일부 통계 수집·적재 실패(부분 완료) / `1` 치명적 오류(대상 통계 전부 수집 실패 포함). 자세한 기준은 "주요 유의사항" 참고
- 실행 요약: 매 실행 1줄이 `logs/run_summary.log` 에 누적됩니다(기존 날짜별 로그는 그대로 유지).
- 실행 기록·이상 알림(v1.17.0): 매 실행 1행이 DB `sys_batch_run_log` 에 남고, 정기 실행(db 모드·전체 범위)이 실패하거나 실패 뒤 다시 성공하면 알림 메일을 보냅니다. 수신 주소는 DB `sys_ops_setting`(운영 콘솔에서 수정), 발신 방식은 `.env` 의 `MAIL_*` 설정입니다(`.env.example` 참고). 시험 발송: `python scripts/send_test_alert.py`.
- 깨진 응답 재수신(v1.23.2): 행 단위 수집기(경기데이터드림·공공데이터포털 등)는 원천이 200 응답에 끊기거나 깨진 본문을 보내면 같은 주소를 2번 더 받아 봅니다. 그래도 깨져 있으면 그 작업을 멈추고(기존 데이터 유지) 알림 메일에 "다시 실행" 안내를 싣습니다. KOSIS 통계표 구조 변경 절차 문서 안내는 KOSIS 실패 메일에만 붙습니다.

## 데이터 분석 모델 (`analysis/`, v1.27.0)

수집한 고용·통계 데이터에 지도학습 모델 3종을 적용하고 결과를 분석 결과 테이블에 적재한다. 결과 테이블은 01-IITP-DABT-Database v1.20.0(`analysis_ml_v1200.sql`)이 만든다.

| 모델 | 원천 | 결과 |
|---|---|---|
| 지원고용 훈련 탈락 요인 — 이진 로지스틱 회귀 (`DROPOUT_LOGIT`) | `emp_dis_supported_emp` | `ana_dropout_factor` 요인·범주별 오즈비 |
| 취업 직종군(8개 군) — 다항 로지스틱 회귀 (`JOBGROUP_MNLOGIT`) | `emp_dis_employment_info` | `ana_job_group_dist` 관측·예측 비율 |
| KOSIS 통계 이상 값 탐지 — 인위 오류 학습 분류 모델 (`KOSIS_ANOMALY`) | `stats_kosis_origin_data` | `ana_anomaly_alert` 이상 의심 값·검토 상태 |

```bash
python3 -m venv .venv-ana && .venv-ana/bin/pip install -r requirements.txt -r requirements-analysis.txt
.venv-ana/bin/python -m analysis run                     # 세 모델, 결과 적재
.venv-ana/bin/python -m analysis run --dry-run --out out/   # 적재 없이 결과 JSON 만
# crontab 예시 — 매월 3일 07:30 (KOSIS·고용 파일데이터 수집 뒤)
30 7 3 * * <PROJECT_DIR>/scripts/run_analysis.sh >> <PROJECT_DIR>/logs/analysis_cron.log 2>&1
```

- 모델 실행마다 `ana_model_run` 1행(버전·원천 판·평가지표), 배치 1회는 `sys_batch_run_log`(`ANA_ML`) 1행. 실패·정상화 알림은 수집 배치와 같다.
- 탈락 요인은 요인 해석용, 직종군 분포는 현재 취업 구조 설명용(적합 직종 추천 아님), 이상 탐지는 원천 대조 후보 목록이다. 개인별 예측값은 저장하지 않는다.
- 방법·평가·결과 읽기: [`docs/ml/README.md`](docs/ml/README.md)

## KOSIS 통계표 구조 변경 대응 (v1.17.0)

KOSIS 가 통계표의 분류 단계·항목 구성을 바꾸면 기존 조회 주소가 실패하거나, 받아도 통합 테이블의 모양이 달라집니다. 이때는 코드를 고치지 않고 `sys_stats_src_api_info` 의 조회 주소(`api_data_url`)와 **통합 테이블 칸 배치 규칙(`intg_col_map`)** 만 고칩니다. 적재 직전에 응답 구조·기존 데이터와의 키 일치·메타 이름 누락을 확인하고, 어긋나면 그 통계만 되돌려 기존 데이터를 지킵니다. 연도 주기 통계는 수집 종료연도를 올해까지 넓혀 요청합니다.

절차: [`docs/operations/kosis-structure-change-runbook.md`](docs/operations/kosis-structure-change-runbook.md)

## 참고
- Python 3.8 이상 권장
- DB 종류: PostgreSQL 권장
- 메모리: 대용량 데이터 처리 시 충분한 메모리 필요 

## 라이선스

이 프로젝트는 MIT 라이선스로 배포됩니다. 전문은 [LICENSE](LICENSE) 파일을 참고하십시오.

본 연구는 정부(과학기술정보통신부)의 재원으로 정보통신기획평가원의 지원을 받아 수행된 연구입니다.
(연구개발과제번호 RS-2024-003976, 데이터 기반 장애인 데이터 탐색·활용 해결기술 개발)
