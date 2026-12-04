"""원천 데이터 읽기 — 운영 DB 또는 추출 CSV.

세 모델이 쓰는 원천은 모두 공개 원천(한국장애인고용공단 파일데이터, KOSIS)을 수집한 표이며,
개인 식별 칸(이름·연락처·주민번호 등)은 원천에도 없다. 읽는 칸도 모델에 필요한 것만 고른다.

CSV 입력(--csv-dir)은 같은 칸 이름의 추출본으로 오프라인 재현·시험을 하기 위한 것이다.
    supported_emp.csv    year, train_type, industry_major, gender, disability_type, education, age, train_result
    employment_info.csv  work_region, job_category, age, disability_type, severity
    kosis_origin.csv     tbl_id, tbl_nm, c1~c4, c1_nm~c4_nm, itm_id, itm_nm, unit_nm, prd_se, prd_de, dt
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd


@dataclass
class Source:
    """모델 하나의 학습 원천과 그 설명(ana_model_run 의 src_* 칸에 들어간다)."""
    frame: pd.DataFrame
    tables: str                 # 원천 테이블 이름(쉼표 구분)
    base_dt: object = None      # 원천 판 기준일(date) — 판 개념이 없으면 None
    note: str = ""              # 원천 범위 설명
    extra: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# 지원고용 훈련생 — 가장 최근 계획년도만 쓴다.
#   계획년도마다 훈련 구성·지사 배정이 달라 여러 해를 섞으면 해마다 다른 기준이 섞인다.
#   해가 쌓이면 연도별로 따로 돌려 비교하는 편이 해석에 맞다.
# ---------------------------------------------------------------------------
_SQL_SUPPORTED = """
    SELECT year, train_type, industry_major, gender, disability_type, education, age, train_result
      FROM emp_dis_supported_emp
     WHERE year = (SELECT max(year) FROM emp_dis_supported_emp)
"""
_SQL_SUPPORTED_BASE = """
    SELECT max(src_base_dt) FROM emp_dis_supported_emp
     WHERE year = (SELECT max(year) FROM emp_dis_supported_emp)
"""

# ---------------------------------------------------------------------------
# 취업 정보 — 가장 최근 판(src_base_dt 최댓값)만. 판마다 같은 취업 건이 다시 들어 있어
# 여러 판을 합치면 같은 사람이 여러 번 세어진다.
# ---------------------------------------------------------------------------
_SQL_EMPLOYMENT = """
    SELECT work_region, job_category, age, disability_type, severity
      FROM emp_dis_employment_info
     WHERE src_base_dt IS NOT DISTINCT FROM (SELECT max(src_base_dt) FROM emp_dis_employment_info)
"""
_SQL_EMPLOYMENT_BASE = "SELECT max(src_base_dt) FROM emp_dis_employment_info"

# ---------------------------------------------------------------------------
# KOSIS 원천 — 연간(prd_se='A') 통계만. 같은 칸이 여러 번 들어 있으면 마지막 적재 행을 쓴다.
# ---------------------------------------------------------------------------
_SQL_KOSIS = """
    SELECT DISTINCT ON (tbl_id, c1, coalesce(c2,''), coalesce(c3,''), coalesce(c4,''), itm_id, prd_de)
           tbl_id, tbl_nm, c1, c2, c3, c4, c1_nm, c2_nm, c3_nm, c4_nm,
           itm_id, itm_nm, unit_nm, prd_se, prd_de, dt
      FROM stats_kosis_origin_data
     WHERE prd_se = 'A'
     ORDER BY tbl_id, c1, coalesce(c2,''), coalesce(c3,''), coalesce(c4,''), itm_id, prd_de, id DESC
"""


def _read_sql(conn, sql) -> pd.DataFrame:
    from sqlalchemy import text
    res = conn.execute(text(sql))
    return pd.DataFrame(res.fetchall(), columns=list(res.keys()))


def _scalar(conn, sql):
    from sqlalchemy import text
    return conn.execute(text(sql)).scalar()


def load_supported_emp(conn=None, csv_dir: str | None = None) -> Source:
    if csv_dir:
        d = pd.read_csv(Path(csv_dir) / "supported_emp.csv")
        d = d[d.year == d.year.max()]
        base = None
    else:
        d = _read_sql(conn, _SQL_SUPPORTED)
        base = _scalar(conn, _SQL_SUPPORTED_BASE)
    year = int(d.year.max()) if len(d) else None
    return Source(d, "emp_dis_supported_emp", base, f"계획년도 {year}, 훈련생 {len(d)}명", {"year": year})


def load_employment(conn=None, csv_dir: str | None = None) -> Source:
    if csv_dir:
        d = pd.read_csv(Path(csv_dir) / "employment_info.csv")
        base = None
    else:
        d = _read_sql(conn, _SQL_EMPLOYMENT)
        base = _scalar(conn, _SQL_EMPLOYMENT_BASE)
    return Source(d, "emp_dis_employment_info", base, f"최신 판 취업 {len(d)}건")


def load_kosis(conn=None, csv_dir: str | None = None) -> Source:
    if csv_dir:
        d = pd.read_csv(Path(csv_dir) / "kosis_origin.csv", dtype=str, keep_default_na=False)
        d = d[d.prd_se == "A"]
    else:
        d = _read_sql(conn, _SQL_KOSIS)
    # DB 의 NULL 과 CSV 의 빈 값을 같은 표기('')로 맞춘다 — 계열 키를 만들 때 둘이 갈리지 않게.
    for c in ("c2", "c3", "c4", "c1_nm", "c2_nm", "c3_nm", "c4_nm", "unit_nm"):
        d[c] = d[c].fillna("").astype(str)
    return Source(d, "stats_kosis_origin_data", None, f"연간 통계 {d.tbl_id.nunique()}개 표, {len(d)}행")
