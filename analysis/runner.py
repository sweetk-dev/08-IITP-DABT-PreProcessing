"""분석 배치 실행 — 원천 읽기 → 모델 실행 → 결과 적재 → 실행 기록·알림.

모델은 서로 독립이다. 한 모델이 실패해도 나머지는 계속 돌고, 배치 상태는
모두 성공 SUCCESS / 일부 실패 PARTIAL / 모두 실패 ERROR 로 sys_batch_run_log 에 남는다
(수집 배치와 같은 기록·알림 경로 ops_alert.record_and_notify, ext_sys='ANA_ML').
"""
from __future__ import annotations

import json
import logging
import time
import traceback
from datetime import datetime
from pathlib import Path

from analysis import ALL_MODELS, ANOMALY, DROPOUT, EXT_SYS, JOBGROUP
from analysis.common import module_version, now_kst, to_jsonable

logger = logging.getLogger("analysis")


def _loader(model_cd):
    from analysis import data
    return {DROPOUT: data.load_supported_emp, JOBGROUP: data.load_employment, ANOMALY: data.load_kosis}[model_cd]


def _model(model_cd):
    from analysis import anomaly, dropout, jobgroup
    return {DROPOUT: dropout, JOBGROUP: jobgroup, ANOMALY: anomaly}[model_cd]


def _write_out(out_dir: Path, model_cd: str, source, result, elapsed: float):
    """결과 JSON — 운영 적재와 별개로 재현·검증 근거를 파일로 남긴다(개인 단위 값 없음)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    doc = {"model_cd": model_cd, "model_ver": module_version(), "src_tables": source.tables,
           "src_base_dt": str(source.base_dt) if source.base_dt else None, "src_note": source.note,
           "elapsed_sec": round(elapsed, 1), **result}
    (out_dir / f"{model_cd}.json").write_text(json.dumps(to_jsonable(doc), ensure_ascii=False, indent=1),
                                              encoding="utf-8")


def run(models=ALL_MODELS, *, engine=None, csv_dir=None, out_dir=None, write_db=True, record=True) -> int:
    """배치 1회. 반환 = 종료 코드(0 성공 / 2 일부 실패 / 1 전부 실패·준비 오류).

    engine   : 원천을 읽고(csv_dir 가 없을 때) 결과를 쓸 DB 엔진
    csv_dir  : 주면 원천을 DB 대신 추출 CSV 에서 읽는다(오프라인 재현)
    out_dir  : 주면 모델별 결과 JSON 을 남긴다
    write_db : False 면 DB 에 아무것도 쓰지 않는다(--dry-run)
    record   : False 면 sys_batch_run_log 기록·알림을 하지 않는다(시험용)
    """
    from analysis import store

    version = module_version()
    start_local = datetime.now()
    out = Path(out_dir) if out_dir else None
    if write_db:
        if engine is None:
            raise ValueError("write_db=True 에는 engine 이 필요하다")
        with engine.connect() as conn:
            if not store.tables_ready(conn):
                logger.error("분석 결과 표(ana_*)가 없다 — 01 Database v1.20.0(analysis_ml_v1200.sql) 적용이 먼저다")
                return 1

    run_ids, failures, ok = [], [], 0
    for model_cd in models:
        t0 = time.time()
        started = now_kst()
        source = None
        try:
            load = _loader(model_cd)
            if csv_dir:
                source = load(csv_dir=csv_dir)
            else:
                with engine.connect() as conn:
                    source = load(conn)
            logger.info("[%s] 원천 %s — %s", model_cd, source.tables, source.note)
            result = _model(model_cd).run(source)
            elapsed = time.time() - t0
            if out:
                _write_out(out, model_cd, source, result, elapsed)
            if write_db:
                saved = store.save_success(engine, model_cd, version, source, result, started, now_kst())
                run_ids.append(saved["run_id"])
                logger.info("[%s] 적재 run_id=%s 결과 %d행 (검토 상태 이어 받음 %d) %.1f초",
                            model_cd, saved["run_id"], saved["rows"], saved["carried"], elapsed)
            else:
                logger.info("[%s] 결과 %d행 (DB 미적재) %.1f초", model_cd, len(result["rows"]), elapsed)
            ok += 1
        except Exception as e:   # noqa: BLE001 — 한 모델 실패가 다른 모델을 막지 않는다
            reason = f"{type(e).__name__}: {e}"[:500]
            logger.error("[%s] 실패: %s\n%s", model_cd, reason, traceback.format_exc())
            failures.append({"id": model_cd, "stage": "batch", "reason": reason})
            if write_db:
                rid = store.save_error(engine, model_cd, version, source, reason, started, now_kst())
                if rid:
                    run_ids.append(rid)

    status = "SUCCESS" if ok == len(models) else ("PARTIAL" if ok else "ERROR")
    end_local = datetime.now()
    logger.info("분석 배치 %s — 성공 %d / 대상 %d", status, ok, len(models))

    if write_db and record:
        import ops_alert
        summary = {"start": start_local.strftime("%Y-%m-%d %H:%M:%S"), "end": end_local.strftime("%Y-%m-%d %H:%M:%S"),
                   "ext_sys": EXT_SYS, "mode": "db", "targets": len(models), "files_ok": ok, "db_ok": ok,
                   "db_fail": len(models) - ok, "status": status,
                   "error": "; ".join(f["reason"] for f in failures)[:1000] or None}
        scope = "ALL" if tuple(models) == tuple(ALL_MODELS) else "PARTIAL"
        alert = ops_alert.record_and_notify(summary, failures, run_scope=scope, engine=engine)
        logger.info("실행 기록·알림: %s", alert)
        try:
            from sqlalchemy import text
            with engine.connect() as conn:
                batch_id = conn.execute(text("SELECT max(run_id) FROM sys_batch_run_log WHERE ext_sys = :e"),
                                        {"e": EXT_SYS}).scalar()
            store.link_batch(engine, run_ids, batch_id)
        except Exception as e:   # noqa: BLE001 — 연결 표시는 부가 정보
            logger.warning("배치 실행 번호 연결 실패: %s", e)

    return {"SUCCESS": 0, "PARTIAL": 2}.get(status, 1)
