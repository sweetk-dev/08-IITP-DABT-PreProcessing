"""분석 결과 적재 — ana_model_run 과 결과 표 3종 (01-IITP-DABT-Database v1.20.0).

한 모델의 실행 행과 결과 행은 한 트랜잭션에 넣는다. 중간에 실패하면 결과가 반쯤 들어간
실행이 남지 않고, 대신 status='ERROR' 실행 행만 따로 남긴다(save_error).

이상 의심 값은 같은 값(통계표·분류값·항목·시점)이 이전 실행에서 검토된 적이 있으면
그 검토 상태·메모·검토자·검토 시각을 이어 받는다. 사람이 이미 '정상 변동'으로 판정한 값을
매번 다시 묻지 않기 위해서다.
"""
from __future__ import annotations

from sqlalchemy import text

from analysis import ANOMALY, DROPOUT, JOBGROUP
from analysis.common import dumps

TABLES = ("ana_model_run", "ana_dropout_factor", "ana_job_group_dist", "ana_anomaly_alert")

MODEL_NAMES = {
    DROPOUT: "중증장애인 지원고용 훈련 탈락 요인(이진 로지스틱 회귀)",
    JOBGROUP: "장애 특성별 취업 직종군(다항 로지스틱 회귀)",
    ANOMALY: "KOSIS 통계 이상 값 탐지(인위 오류 학습 분류 모델)",
}
ALGORITHMS = {
    DROPOUT: "로지스틱 회귀(statsmodels Logit, 기준 범주 대비 오즈비) + 반복 층화 5겹 교차검증(scikit-learn)",
    JOBGROUP: "다항 로지스틱 회귀(scikit-learn, 장애유형x정도 교호작용) + 층화 5겹 교차검증, 비교 HGB",
    ANOMALY: "HistGradientBoosting 분류(인위 오류 7종 학습) + 계열 분리 평가, 비교 규칙·Isolation Forest",
}


def tables_ready(conn) -> bool:
    """결과 표 4개가 모두 있는지(01 v1.20.0 적용 여부)."""
    n = conn.execute(text("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                          "WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname = ANY(:t)"),
                     {"t": list(TABLES)}).scalar()
    return n == len(TABLES)


def _insert_run(conn, model_cd, version, source, result, status, started, finished, error=None) -> int:
    return conn.execute(text("""
        INSERT INTO ana_model_run (model_cd, model_nm, model_ver, algorithm, src_tables, src_base_dt, src_note,
                                   n_rows, metrics, params, status, error_summary, started_at, finished_at)
        VALUES (:model_cd, :model_nm, :model_ver, :algorithm, :src_tables, :src_base_dt, :src_note,
                :n_rows, CAST(:metrics AS jsonb), CAST(:params AS jsonb), :status, :error, :started, :finished)
        RETURNING run_id"""), {
        "model_cd": model_cd, "model_nm": MODEL_NAMES[model_cd], "model_ver": version,
        "algorithm": ALGORITHMS[model_cd],
        "src_tables": getattr(source, "tables", None) or "-",
        "src_base_dt": getattr(source, "base_dt", None),
        "src_note": (getattr(source, "note", "") or "")[:500] or None,
        "n_rows": (result or {}).get("n_rows"),
        "metrics": dumps((result or {}).get("metrics", {})),
        "params": dumps((result or {}).get("params")) if result else None,
        "status": status, "error": (error or "")[:1000] or None,
        "started": started, "finished": finished,
    }).scalar_one()


def _insert_dropout(conn, run_id, rows):
    if rows:
        conn.execute(text("""
            INSERT INTO ana_dropout_factor (run_id, factor_cd, factor_nm, category_nm, ref_category_nm, is_reference,
                                            n_obs, n_events, odds_ratio, ci_low, ci_high, p_value)
            VALUES (:run_id, :factor_cd, :factor_nm, :category_nm, :ref_category_nm, :is_reference,
                    :n_obs, :n_events, :odds_ratio, :ci_low, :ci_high, :p_value)"""),
            [{**r, "run_id": run_id} for r in rows])


def _insert_jobgroup(conn, run_id, rows):
    if rows:
        conn.execute(text("""
            INSERT INTO ana_job_group_dist (run_id, dist_type, dis_type, severity, age_band, sido, job_group,
                                            n_obs, observed_ratio, predicted_ratio)
            VALUES (:run_id, :dist_type, :dis_type, :severity, :age_band, :sido, :job_group,
                    :n_obs, :observed_ratio, :predicted_ratio)"""),
            [{**r, "run_id": run_id} for r in rows])


# 같은 값의 가장 최근 검토 결과(미검토 'NEW' 는 제외)
_SQL_PREV_REVIEW = """
    SELECT DISTINCT ON (tbl_id, c1, coalesce(c2,''), coalesce(c3,''), coalesce(c4,''), itm_id, prd_de)
           tbl_id, c1, coalesce(c2,'') AS c2, coalesce(c3,'') AS c3, coalesce(c4,'') AS c4, itm_id, prd_de,
           review_status, review_note, reviewed_by, reviewed_at
      FROM ana_anomaly_alert
     WHERE review_status <> 'NEW' AND tbl_id = ANY(:tbls)
     ORDER BY tbl_id, c1, coalesce(c2,''), coalesce(c3,''), coalesce(c4,''), itm_id, prd_de, alert_id DESC
"""


def _alert_key(r) -> tuple:
    return (r["tbl_id"], r["c1"], r.get("c2") or "", r.get("c3") or "", r.get("c4") or "", r["itm_id"], str(r["prd_de"]))


def _insert_anomaly(conn, run_id, rows) -> int:
    """알림 행 적재. 이어 받은 검토 상태 건수를 돌려준다."""
    if not rows:
        return 0
    tbls = sorted({r["tbl_id"] for r in rows})
    prev = {}
    for p in conn.execute(text(_SQL_PREV_REVIEW), {"tbls": tbls}).mappings():
        prev[(p["tbl_id"], p["c1"], p["c2"], p["c3"], p["c4"], p["itm_id"], p["prd_de"])] = p
    params, carried = [], 0
    for r in rows:
        p = prev.get(_alert_key(r))
        if p is not None:
            carried += 1
        params.append({**r, "run_id": run_id,
                       "review_status": p["review_status"] if p is not None else "NEW",
                       "review_note": p["review_note"] if p is not None else None,
                       "reviewed_by": p["reviewed_by"] if p is not None else None,
                       "reviewed_at": p["reviewed_at"] if p is not None else None})
    conn.execute(text("""
        INSERT INTO ana_anomaly_alert (run_id, tbl_id, tbl_nm, c1, c2, c3, c4, itm_id, series_label, unit_nm,
                                       prd_de, dt_value, prev_prd_de, prev_value, score, score_rank, reason,
                                       review_status, review_note, reviewed_by, reviewed_at)
        VALUES (:run_id, :tbl_id, :tbl_nm, :c1, :c2, :c3, :c4, :itm_id, :series_label, :unit_nm,
                :prd_de, :dt_value, :prev_prd_de, :prev_value, :score, :score_rank, :reason,
                :review_status, :review_note, :reviewed_by, :reviewed_at)"""), params)
    return carried


_INSERTERS = {DROPOUT: _insert_dropout, JOBGROUP: _insert_jobgroup, ANOMALY: _insert_anomaly}


def save_success(engine, model_cd, version, source, result, started, finished) -> dict:
    """실행 행 + 결과 행을 한 트랜잭션으로 넣는다. 반환: {'run_id', 'rows', 'carried'}."""
    with engine.begin() as conn:
        run_id = _insert_run(conn, model_cd, version, source, result, "SUCCESS", started, finished)
        carried = _INSERTERS[model_cd](conn, run_id, result["rows"])
    return {"run_id": run_id, "rows": len(result["rows"]), "carried": carried or 0}


def save_error(engine, model_cd, version, source, error, started, finished) -> int | None:
    """실패 실행 행만 남긴다. 이것마저 실패하면 None(배치 기록에는 남는다)."""
    try:
        with engine.begin() as conn:
            return _insert_run(conn, model_cd, version, source, None, "ERROR", started, finished, error)
    except Exception:   # noqa: BLE001 — 실패 기록의 실패가 배치를 멈추게 하지 않는다
        return None


def link_batch(engine, run_ids, batch_run_id):
    """같은 배치에서 만든 모델 실행 행에 sys_batch_run_log.run_id 를 적는다."""
    if not run_ids or batch_run_id is None:
        return
    with engine.begin() as conn:
        conn.execute(text("UPDATE ana_model_run SET batch_run_id = :b WHERE run_id = ANY(:ids)"),
                     {"b": batch_run_id, "ids": list(run_ids)})
