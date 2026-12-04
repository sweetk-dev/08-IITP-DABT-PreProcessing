#!/usr/bin/env bash
# 데이터 분석 모델 배치 실행 래퍼 (스케줄러용)
# - 단일 인스턴스 보장(flock) — 수집 배치(run_collect.sh)와 별개의 잠금 파일
# - 분석 전용 가상환경(.venv-ana) 사용. 없으면 중단한다(수집 가상환경에는 분석 의존성이 없다)
# - 사용법:  run_analysis.sh [모델코드 ...]   (생략하면 세 모델 모두 — 정기 실행은 생략형)
#     모델을 고르면 수동 실행(PARTIAL)으로 기록되고 실패 알림을 보내지 않는다
#     예) run_analysis.sh KOSIS_ANOMALY
# - 결과 JSON 은 logs/analysis/<시각>/ 에 남는다(재현·검증 근거)
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_DIR"

LOCKFILE="$PROJECT_DIR/.run_analysis.lock"
exec 9>"$LOCKFILE"
if ! flock -n 9; then
  echo "[$(date '+%F %T')] analysis already running, skip this trigger" >&2
  exit 0
fi

if [ ! -f "$PROJECT_DIR/.venv-ana/bin/activate" ]; then
  echo "[$(date '+%F %T')] .venv-ana 없음 — requirements-analysis.txt 로 분석 가상환경을 먼저 만든다" >&2
  exit 1
fi
# shellcheck disable=SC1091
. "$PROJECT_DIR/.venv-ana/bin/activate"

OUT="$PROJECT_DIR/logs/analysis/$(date '+%Y%m%d_%H%M%S')"
MODELS=()
if [ "$#" -gt 0 ]; then MODELS=(--models "$@"); fi

echo "[$(date '+%F %T')] run_analysis start (${*:-ALL})"
python -m analysis run "${MODELS[@]}" --out "$OUT"
rc=$?
echo "[$(date '+%F %T')] run_analysis end exit=$rc out=$OUT"
exit $rc
