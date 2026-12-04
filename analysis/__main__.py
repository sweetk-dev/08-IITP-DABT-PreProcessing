"""분석 배치 실행 명령.

    python -m analysis run                         # 세 모델 모두, 운영 DB(.env 의 DB_URL)에서 읽고 결과 적재
    python -m analysis run --models DROPOUT_LOGIT JOBGROUP_MNLOGIT   # 고용 자료 두 모델만(고용 수집 뒤)
    python -m analysis run --models KOSIS_ANOMALY  # 이상 탐지만(KOSIS 수집 뒤)
    python -m analysis run --dry-run --out out/    # DB 는 읽기만, 결과는 JSON 파일로만
    python -m analysis run --csv-dir data/ --out out/   # 추출 CSV 로 오프라인 재현(DB 접속 없음)

종료 코드: 0 성공 / 2 일부 모델 실패 / 1 전부 실패·준비 오류.
정기 실행은 scripts/run_analysis.sh 를 쓴다(중복 실행 방지·분석용 가상환경 사용).
"""
from __future__ import annotations

import argparse
import logging
import sys

from analysis import ALL_MODELS


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m analysis")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="모델 학습·평가·결과 적재")
    r.add_argument("--models", nargs="*", choices=ALL_MODELS, default=list(ALL_MODELS))
    r.add_argument("--db-url", help="DB 주소(없으면 .env 의 DB_URL)")
    r.add_argument("--csv-dir", help="원천을 추출 CSV 에서 읽는다(DB 접속 없음, 적재 없음)")
    r.add_argument("--out", help="모델별 결과 JSON 을 남길 폴더")
    r.add_argument("--dry-run", action="store_true", help="DB 는 읽기만 하고 결과를 적재하지 않는다")
    r.add_argument("--no-record", action="store_true", help="배치 실행 기록(sys_batch_run_log)·알림을 남기지 않는다")
    a = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass

    from analysis import runner
    from analysis.common import make_engine

    # 모델 순서는 고정(ALL_MODELS 순) — 실행 기록 비교가 쉽도록
    models = [m for m in ALL_MODELS if m in a.models]
    if a.csv_dir:
        return runner.run(models, csv_dir=a.csv_dir, out_dir=a.out, write_db=False, record=False)
    write_db = not a.dry_run
    engine = make_engine(a.db_url, read_only=not write_db)
    return runner.run(models, engine=engine, out_dir=a.out, write_db=write_db, record=write_db and not a.no_record)


if __name__ == "__main__":
    sys.exit(main())
