# 데이터 분석 모델 (`analysis/`)

수집 DB 의 고용·통계 데이터에 지도학습 모델 3종을 적용하고, 교차검증 성능과 결과를 분석 결과 테이블에 적재한다.
결과는 분석 도구(대시보드)와 데이터 품질 점검에서 읽는다. 적재 테이블은 01-IITP-DABT-Database v1.20.0(`analysis_ml_v1200.sql`)이 만든다.

| 모델 코드 | 내용 | 원천 | 결과 테이블 |
|---|---|---|---|
| `DROPOUT_LOGIT` | 중증장애인 지원고용 훈련 중도 탈락 요인 — 이진 로지스틱 회귀 | `emp_dis_supported_emp` 최신 계획년도 | `ana_dropout_factor` |
| `JOBGROUP_MNLOGIT` | 장애유형·장애정도·연령·지역에 따른 취업 직종군(8개 군) — 다항 로지스틱 회귀 | `emp_dis_employment_info` 최신 판 | `ana_job_group_dist` |
| `KOSIS_ANOMALY` | KOSIS 연간 통계 계열의 이상 값 탐지 — 인위 오류를 넣어 학습한 분류 모델 | `stats_kosis_origin_data` (연간) | `ana_anomaly_alert` |

모든 실행은 `ana_model_run` 에 모델마다 1행(버전·원천 판·건수·평가지표·재현 설정), 배치 1회는 `sys_batch_run_log`(`ext_sys='ANA_ML'`)에 남는다.
배치가 실패하거나 실패 뒤 다시 성공하면 수집 배치와 같은 경로로 알림 메일을 보낸다.

## 결과의 성격 — 쓰기 전에 읽을 것

- **탈락 요인 모델은 요인 해석용이다.** 탈락자가 적어(약 5%) 예측력(AUC 0.6 대)이 낮으므로 개인별 탈락을 미리 맞히는 데 쓰지 않는다. 개인별 예측값은 만들지도 저장하지도 않는다.
- **직종군 분포는 "지금 어디에 취업하고 있나"를 설명할 뿐 "어디가 적합한가"가 아니다.** 추천에 그대로 쓰면 현재의 쏠림(청소·단순직)을 굳힌다. 일자리 추천 정확도 지표와도 다른 값이다.
- **이상 탐지 결과는 원천과 대조해 볼 후보 목록이다.** 값을 자동으로 고치지 않는다.
- 결과 테이블에는 범주·묶음 단위 집계와 통계표 값만 들어간다. 개인 식별 칸은 원천에도 결과에도 없다.

## 방법

### 탈락 요인 (이진 로지스틱 회귀)
- 설명 변수 6개(범주형): 훈련구분, 장애유형(상위 6개·기타), 학력(7개 묶음), 훈련 산업(상위 9개·기타산업), 연령대(6개), 성별. 장애정도는 거의 모두 중증이라 뺀다.
- 해석용 적합: 전체 자료로 적합해 범주별 오즈비·95% 신뢰구간·유의확률(Wald). 요인마다 가장 많은 범주를 기준 범주(오즈비 1)로 둔다.
- 예측력 점검: 반복 층화 5겹 교차검증(5겹 × 20회) — AUC, PR-AUC(무작위 기준 = 탈락률), Brier(평균 탈락률 기준선과 비교).
- 요인 30개 안팎을 함께 보므로 유의확률 0.05 아래가 1~2개는 우연히 나올 수 있다.

### 취업 직종군 (다항 로지스틱 회귀)
- 직종 33종 안팎 → 8개 직종군. 설명 변수: 장애유형(200건 미만은 기타), 장애정도, 근무 시도, 연령대(11개), 장애유형×정도 교호작용.
- 층화 5겹 교차검증 — 정확도·상위 2개 포함률·매크로 F1·로그 손실. 비교: 최빈 직종군 기준선, 트리 모델(HGB).
- `BY_DIS` 장애유형·정도 묶음별 관측 비율과 예측 비율(관측 30건 미만 묶음은 적재하지 않음), `BY_AGE` 장애유형·정도·시도를 고정하고 연령대만 바꾼 예측 비율(건수 상위 3개 조합).

### 통계 이상 탐지 (인위 오류 학습)
- 계열 = (통계표, 분류값 1~4, 항목), 숫자 값이 5개 시점 이상인 연간 계열.
- 특징: 계열 평소 변동폭 대비 변화, 같은 표·같은 해 다른 계열 대비 변화, 튀었다 돌아오는 모양, 계열 수준 이탈, 비율 범위 밖.
- 정답이 없으므로 실제 계열에 흔한 오류 7종(10배·1000배·1/10·0·인접 자릿수 뒤바뀜·다른 칸 값 혼입·15% 어긋남)을 넣어 학습한다.
- 평가: 계열 1/3 을 평가 전용으로 떼어 학습에 쓰지 않고, 알림 비율을 0.5%·1%·2% 로 고정해 탐지율·알림 정확도를 변화율 규칙·Isolation Forest 와 같은 조건으로 비교한다(5회 반복).
- 운영: 전 계열로 다시 학습한 모델로 원자료에 점수를 매겨 **점수 0.3 이상**(최대 500건)을 올린다.
  - 비율 칸이 0~100 밖인 값은 점수와 상관없이 올린다.
  - 비율이 아니라 점수로 자르는 이유: 평가의 알림 비율은 넣은 오류 비율(1%)을 알기 때문에 쓸 수 있다. 실제 원천은 오류 비율을 모르므로, 비율로 자르면 깨끗한 달에도 같은 수의 값이 '의심'으로 채워진다. 점수 0.3 은 평가에서 알림 비율 1% 와 같은 운영점(탐지율 약 74%·알림 정확도 약 71%)이고, 0.1~0.3 구간은 평가 자료에서도 실제 오류 비율이 5~12% 다. 실행마다 `metrics.min_score_op`(이 기준의 평가 성능)·`metrics.score_bins`(점수 구간별 실제 오류 비율)를 남긴다.
  - 순위표(분류값이 '1순위·2순위…'인 다빈도 질환 표)는 같은 표의 질병코드로 계열을 다시 묶는다.
  - 인원·개수 단위에서 직전 대비 절대 변화가 10 미만이면 알림에서 뺀다.
  - 같은 표·같은 시점 알림은 점수 상위 20건만 남기고 접힌 건수는 실행 요약(`metrics.real.top_table_years`)에 남긴다.
  - 같은 값이 이전 실행에서 검토됐으면 검토 상태(`review_status`)를 이어 받는다.

재현 설정(범주 묶음 규칙 판, 기준 범주, 난수 고정값, 최소 점수 등)은 실행마다 `ana_model_run.params` 에 남는다.
원천을 읽은 순서와 상관없이 같은 자료면 같은 결과가 나오도록 학습 전에 정렬한다.

## 설치

분석 의존성은 수집 배치와 분리한다. 수집 가상환경(`.venv`)은 그대로 두고 분석 전용 가상환경을 만든다.

```bash
python3 -m venv .venv-ana
.venv-ana/bin/pip install -r requirements.txt -r requirements-analysis.txt
```

## 실행

```bash
python -m analysis run                                        # 세 모델 모두 — .env 의 DB_URL 에서 읽고 결과 적재
python -m analysis run --models DROPOUT_LOGIT JOBGROUP_MNLOGIT   # 고용 자료 두 모델만
python -m analysis run --models KOSIS_ANOMALY                 # 이상 탐지만
python -m analysis run --dry-run --out out/                   # DB 는 읽기만, 결과는 JSON 파일로만
python -m analysis run --csv-dir data/ --out out/             # 추출 CSV 로 오프라인 재현(DB 접속 없음)
```

- 종료 코드: `0` 성공 / `2` 일부 모델 실패 / `1` 전부 실패 또는 결과 테이블 없음.
- 한 모델이 실패해도 나머지는 계속 돈다. 실패한 모델은 `ana_model_run` 에 `status='ERROR'` 행만 남는다.
- 실행 시간(약 6.7만 건 취업 자료, 14만 행 KOSIS 원천 기준): 전체 1~2분.

정기 실행은 원천 수집이 모두 끝난 뒤 세 모델을 한 번에 돌린다(중복 실행 방지, `.venv-ana` 사용, 결과 JSON 을 `logs/analysis/<시각>/` 에 보관).
세 모델을 모두 돌린 실행만 정기 실행(전체 범위)으로 보고 실패·정상화 알림을 보낸다 — 모델을 골라 돌린 실행은 수동 실행으로 기록만 남는다.

```bash
# crontab 예시 — 매월 3일 07:30 (KOSIS 03:00 · 고용 파일데이터 04:40~05:00 수집 뒤)
30 7 3 * *     <PROJECT_DIR>/scripts/run_analysis.sh >> <PROJECT_DIR>/logs/analysis_cron.log 2>&1
```

## 결과 읽기

```sql
-- 모델별 최근 성공 실행과 평가지표
SELECT model_cd, run_id, model_ver, src_base_dt, n_rows, metrics FROM v_ana_model_latest;

-- 최신 탈락 요인 (유의한 것부터)
SELECT f.factor_nm, f.category_nm, f.ref_category_nm, f.odds_ratio, f.ci_low, f.ci_high, f.p_value, f.n_obs, f.n_events
  FROM ana_dropout_factor f JOIN v_ana_model_latest l ON l.run_id = f.run_id
 WHERE f.is_reference = 'N' ORDER BY f.p_value;

-- 장애유형·정도별 직종군 (관측 vs 예측)
SELECT g.dis_type, g.severity, g.job_group, g.n_obs, g.observed_ratio, g.predicted_ratio
  FROM ana_job_group_dist g JOIN v_ana_model_latest l ON l.run_id = g.run_id
 WHERE g.dist_type = 'BY_DIS' ORDER BY g.dis_type, g.severity, g.observed_ratio DESC;

-- 검토할 이상 의심 값
SELECT a.score_rank, a.tbl_nm, a.series_label, a.prev_prd_de, a.prev_value, a.prd_de, a.dt_value, a.reason
  FROM ana_anomaly_alert a JOIN v_ana_model_latest l ON l.run_id = a.run_id
 WHERE a.review_status = 'NEW' ORDER BY a.score_rank;
```

이상 의심 값을 원천과 대조한 뒤 검토 결과를 남긴다. 다음 실행에서 같은 값이 다시 잡히면 이 상태를 이어 받는다.

```sql
UPDATE ana_anomaly_alert
   SET review_status = 'NORMAL',          -- ERROR 원천 오류 확인 / NORMAL 정상 변동 / EXCLUDE 탐지 대상 아님
       review_note = 'KOSIS 원표 대조 — 해당 연도 조사 방식 변경',
       reviewed_by = '<검토자>', reviewed_at = now()
 WHERE alert_id = <alert_id>;
```

## 시험

```bash
python -m pytest -q tests/test_analysis.py                                   # 합성 자료 단위 시험
ITEST_DB_URL=<검증용 DB 주소> python -m pytest -q tests/test_analysis.py      # + 결과 적재 통합 시험(itest_ana 스키마에만 씀)
```

분석 의존성이 없는 환경(수집 가상환경)에서는 단위 시험이 건너뛰어진다.
