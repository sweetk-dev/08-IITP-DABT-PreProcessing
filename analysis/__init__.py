"""데이터 분석 모델(머신러닝) 모듈.

수집 DB 의 고용·통계 데이터에 지도학습 모델을 적용하고, 교차검증 성능과 결과를
분석 결과 테이블(01-IITP-DABT-Database v1.20.0 의 ana_*)에 적재한다.

    DROPOUT_LOGIT     중증장애인 지원고용 훈련 중도 탈락 요인 — 이진 로지스틱 회귀
                      원천 emp_dis_supported_emp → ana_dropout_factor (요인·범주별 오즈비)
    JOBGROUP_MNLOGIT  장애유형·장애정도·연령·지역에 따른 취업 직종군(8개 군) — 다항 로지스틱 회귀
                      원천 emp_dis_employment_info(최신 판) → ana_job_group_dist (관측·예측 비율)
    KOSIS_ANOMALY     KOSIS 연간 통계 계열의 이상 값 탐지 — 인위 오류를 넣어 학습한 분류 모델
                      원천 stats_kosis_origin_data → ana_anomaly_alert (이상 의심 값·검토 상태)

모든 모델 실행은 ana_model_run 에 1행씩 남고, 배치 1회는 sys_batch_run_log(ext_sys='ANA_ML')에 남는다.

모델 결과의 성격
    - 탈락 요인·직종군 모델은 "요인과 현재 구조를 설명"하는 용도다. 개인별 예측값은 만들지도
      저장하지도 않는다. 직종군 분포는 지금 어디에 취업하고 있는지를 보여 줄 뿐 적합 직종 추천이 아니다.
    - 이상 탐지는 "사람이 원천과 대조해 볼 후보 목록"이다. 자동으로 값을 고치지 않는다.

실행 방법은 ``python -m analysis --help`` 와 docs/ml/README.md 를 본다.
의존성은 수집 배치와 분리된 requirements-analysis.txt 로 설치한다(별도 가상환경 권장).
"""

# 모델 코드 — ana_model_run.model_cd 와 같은 값
DROPOUT = "DROPOUT_LOGIT"
JOBGROUP = "JOBGROUP_MNLOGIT"
ANOMALY = "KOSIS_ANOMALY"
ALL_MODELS = (DROPOUT, JOBGROUP, ANOMALY)

# 배치 실행 기록(sys_batch_run_log.ext_sys)과 알림에 쓰는 작업 식별자
EXT_SYS = "ANA_ML"

__all__ = ["DROPOUT", "JOBGROUP", "ANOMALY", "ALL_MODELS", "EXT_SYS",
           "common", "data", "dropout", "jobgroup", "anomaly", "store", "runner"]
