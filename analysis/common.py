"""분석 모듈 공통 도구 — 버전 읽기, DB 엔진, JSON 직렬화, 시각.

수집 배치 모듈(main.py·db.py)은 임포트 시점에 수집기·엔진을 만든다. 분석 모듈은 그 부작용을
피하려고 main.py 를 임포트하지 않고 버전 문자열만 파일에서 읽는다.
"""
from __future__ import annotations

import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
ROOT = Path(__file__).resolve().parent.parent


def module_version() -> str:
    """main.py 의 __version__ 값(08 PreProcessing 버전). 읽지 못하면 'unknown'.

    ana_model_run.model_ver 에 남겨, 결과가 어느 코드로 만들어졌는지 추적한다.
    """
    try:
        text = (ROOT / "main.py").read_text(encoding="utf-8")
        m = re.search(r'^__version__\s*=\s*"([^"]+)"', text, re.M)
        return m.group(1) if m else "unknown"
    except OSError:
        return "unknown"


def now_kst() -> datetime:
    return datetime.now(KST)


def make_engine(db_url: str | None = None, read_only: bool = False):
    """SQLAlchemy 엔진. db_url 이 없으면 .env 의 DB_URL(config.get_db_url).

    read_only=True 면 세션 기본 트랜잭션을 읽기 전용으로 둔다(--dry-run 에서 원천만 읽을 때).
    세션 시간대는 수집 배치(db.py)와 같이 KST 로 고정한다 — timestamptz 를 문자열로 비교할 때
    배치 기록과 어긋나지 않게 하기 위해서다.
    """
    from sqlalchemy import create_engine
    if not db_url:
        from dotenv import load_dotenv
        load_dotenv()
        from config import get_db_url
        db_url = get_db_url()
    if not db_url:
        raise SystemExit("DB 주소가 없다 — --db-url 또는 .env 의 DB_URL")
    opts = "-c timezone=Asia/Seoul"
    if read_only:
        opts += " -c default_transaction_read_only=on"
    return create_engine(db_url, pool_pre_ping=True, connect_args={"connect_timeout": 10, "options": opts})


def to_jsonable(obj):
    """numpy·pandas 값을 JSON 으로 쓸 수 있는 파이썬 값으로 바꾼다. NaN·무한대는 None."""
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        f = float(obj)
        return None if (math.isnan(f) or math.isinf(f)) else f
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    return obj


def dumps(obj) -> str:
    return json.dumps(to_jsonable(obj), ensure_ascii=False)


def rnd(x, n=4):
    """보고·적재용 반올림. NaN 은 None."""
    if x is None:
        return None
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return round(f, n)
