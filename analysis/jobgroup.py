"""장애 특성별 취업 직종군 — 다항 로지스틱 회귀.

자료: emp_dis_employment_info 최신 판 (취업 1건 = 1행).
목표 변수: 직종(job_category, 33종 안팎)을 8개 직종군으로 묶은 값.
    청소·개인서비스 / 사무·관리 / 복지·보건·돌봄·교육 / 제조·생산 / 경호·경비 /
    음식·판매·기타서비스 / 예술·스포츠 / 건설·농림·연구 등
설명 변수: 장애유형(200건 미만 유형은 '기타'), 장애정도, 근무 지역 시도, 연령대(11개),
           장애유형×장애정도 교호작용.

산출
  - 교차검증(층화 5겹) 성능: 정확도·상위 2개 포함률·매크로 F1·로그 손실.
    비교 기준선 = 학습 자료의 최빈 직종군을 늘 답하는 방법, 비교 모델 = 트리 모델(HGB).
  - BY_DIS: 장애유형·정도 묶음별 직종군 관측 비율과 모델 예측 비율(연령·지역은 자료 분포 그대로 평균).
  - BY_AGE: 장애유형·정도·시도를 고정하고 연령대만 바꿨을 때의 예측 비율.

해석 주의 — 이 결과는 "지금 어디에 취업하고 있나"를 설명할 뿐 "어디가 적합한가"가 아니다.
추천에 그대로 쓰면 현재의 쏠림(청소·단순직)을 굳힌다. 일자리 추천 정확도 지표와도 다른 값이다.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd

from analysis.common import rnd

RULE_VERSION = "2026-12-04"

# 직종 → 직종군. 표에 없는 직종은 job_group() 의 규칙으로 정한다.
JOB_GROUP_MAP = {
    "청소 및 기타 개인서비스직": "청소·개인서비스",
    "경영·행정·사무직": "사무·관리", "관리직(임원·부서장)": "사무·관리", "금융·보험직": "사무·관리", "법률직": "사무·관리",
    "경호·경비직": "경호·경비",
    "사회복지·종교직": "복지·보건·돌봄·교육", "보건·의료직": "복지·보건·돌봄·교육",
    "돌봄 서비스직(간병·육아)": "복지·보건·돌봄·교육", "교육직": "복지·보건·돌봄·교육",
    "음식 서비스직": "음식·판매·기타서비스", "영업·판매직": "음식·판매·기타서비스",
    "미용·예식 및 반려동물 서비스직": "음식·판매·기타서비스", "여행·숙박·오락 서비스직": "음식·판매·기타서비스",
    "운전·운송직": "음식·판매·기타서비스",
    "예술·디자인·방송직": "예술·스포츠", "스포츠·레크리에이션직": "예술·스포츠",
}

DIS_MIN_N = 200          # 이 건수 미만인 장애유형은 '기타'로 묶는다(추정이 흔들리는 것을 막는다)
GROUP_MIN_N = 30         # BY_DIS 로 적재할 장애유형·정도 묶음의 최소 관측 건수
AGE_BINS = [0, 24, 29, 34, 39, 44, 49, 54, 59, 64, 69, 120]
AGE_LABELS = ["~24", "25-29", "30-34", "35-39", "40-44", "45-49", "50-54", "55-59", "60-64", "65-69", "70~"]
FEATS = ["dis", "severity", "sido", "ageb"]
CV_SPLITS, CV_SEED = 5, 42
N_AGE_PROFILES = 3       # BY_AGE 로 보여 줄 장애유형·정도 조합 수(건수 상위)
AGE_PROFILE_FIRST = ("지적장애", "중증")   # 맨 앞에 둘 조합(취업 건수가 가장 많은 조합)


def job_group(x: str) -> str:
    if x in JOB_GROUP_MAP:
        return JOB_GROUP_MAP[x]
    x = str(x)
    if "생산" in x or "제조 단순" in x or "정비" in x:
        return "제조·생산"
    return "건설·농림·연구 등"


def prepare(d: pd.DataFrame) -> pd.DataFrame:
    d = d.copy()
    d = d[d.job_category.notna() & d.disability_type.notna() & d.severity.notna() & d.work_region.notna()]
    d = d[pd.to_numeric(d.age, errors="coerce").notna()]
    d["age"] = d.age.astype(float)
    d["grp"] = d.job_category.map(job_group)
    vc = d.disability_type.value_counts()
    d["dis"] = d.disability_type.where(d.disability_type.map(vc) >= DIS_MIN_N, "기타")
    d["sido"] = d.work_region.astype(str).str.split().str[0].replace({"세종특별자치시": "세종"})
    d["ageb"] = pd.cut(d.age, AGE_BINS, labels=AGE_LABELS).astype(str)
    # 교차검증 분할이 원천을 읽은 순서에 따라 달라지지 않게 모델에 쓰는 칸으로 정렬한다
    d = d.sort_values(FEATS + ["age", "grp"], kind="stable")
    return d.reset_index(drop=True)


def design(d: pd.DataFrame, columns=None) -> pd.DataFrame:
    """0/1 설계 행렬: 주효과 4개 + 장애유형×정도 교호작용. columns 를 주면 그 칸 순서로 맞춘다."""
    X = pd.get_dummies(d[FEATS]).astype(float)
    X2 = pd.get_dummies(d["dis"] + "_" + d["severity"], prefix="int").astype(float)
    XA = pd.concat([X, X2], axis=1)
    if columns is not None:
        XA = XA.reindex(columns=columns, fill_value=0.0)
    return XA


def cross_validate(d: pd.DataFrame, XA: pd.DataFrame) -> dict:
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import accuracy_score, f1_score, log_loss, top_k_accuracy_score
    from sklearn.model_selection import StratifiedKFold

    y = d.grp.values
    classes = sorted(set(y))
    skf = StratifiedKFold(CV_SPLITS, shuffle=True, random_state=CV_SEED)
    rows = {"baseline": [], "model": [], "hgb": []}
    cat = d[FEATS].astype("category").apply(lambda s: s.cat.codes)
    for tr, te in skf.split(XA, y):
        prior = pd.Series(y[tr]).value_counts(normalize=True).reindex(classes).fillna(0).values
        pb = np.tile(prior, (len(te), 1))
        rows["baseline"].append((accuracy_score(y[te], [classes[prior.argmax()]] * len(te)), 0.0,
                                 top_k_accuracy_score(y[te], pb, k=2, labels=classes),
                                 log_loss(y[te], pb, labels=classes)))
        for name, XX, mdl in [
            ("model", XA, LogisticRegression(max_iter=3000, C=1.0)),
            ("hgb", cat, HistGradientBoostingClassifier(categorical_features=list(range(len(FEATS))),
                                                        max_iter=300, learning_rate=0.08, random_state=0)),
        ]:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                mdl.fit(XX.iloc[tr], y[tr])
            p = mdl.predict_proba(XX.iloc[te])
            pred = np.array(mdl.classes_)[p.argmax(1)]
            rows[name].append((accuracy_score(y[te], pred), f1_score(y[te], pred, average="macro"),
                               top_k_accuracy_score(y[te], p, k=2, labels=mdl.classes_),
                               log_loss(y[te], p, labels=mdl.classes_)))
    out = {}
    for k, v in rows.items():
        a = np.array(v).mean(0)
        out[k] = {"accuracy": rnd(a[0], 4), "macro_f1": rnd(a[1], 4), "top2": rnd(a[2], 4), "log_loss": rnd(a[3], 4)}
    return out


def _age_profiles(d: pd.DataFrame):
    """BY_AGE 조합: 지적장애·중증을 맨 앞에, 나머지는 취업 건수 상위 조합. 시도는 전체 최빈 시도."""
    sido = d.sido.value_counts().index[0]
    combos = (d.groupby(["dis", "severity"]).size().sort_values(ascending=False).index.tolist())
    combos = [c for c in combos if c[0] != "기타"]
    ordered = ([AGE_PROFILE_FIRST] if AGE_PROFILE_FIRST in combos else []) + \
              [c for c in combos if c != AGE_PROFILE_FIRST]
    return [(dis, sev, sido) for dis, sev in ordered[:N_AGE_PROFILES]]


def run(source) -> dict:
    from sklearn.linear_model import LogisticRegression

    d = prepare(source.frame)
    if len(d) < 1000 or d.grp.nunique() < 3:
        raise ValueError(f"자료가 너무 적다 (행 {len(d)}, 직종군 {d.grp.nunique()})")
    XA = design(d)
    cv = cross_validate(d, XA)

    # 전체 자료 적합 — 예측 비율 산출용
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        lr = LogisticRegression(max_iter=3000).fit(XA, d.grp.values)
    classes = list(lr.classes_)
    P = pd.DataFrame(lr.predict_proba(XA), columns=classes)

    rows = []
    # BY_DIS — 전체 행 1묶음 + 장애유형·정도 묶음
    groups = [("전체", "전체", np.ones(len(d), bool))]
    for (dis, sev), idx in d.groupby(["dis", "severity"]).groups.items():
        mask = np.zeros(len(d), bool); mask[np.asarray(idx)] = True
        groups.append((dis, sev, mask))
    for dis, sev, mask in groups:
        n = int(mask.sum())
        if n < GROUP_MIN_N:
            continue
        obs = d.loc[mask, "grp"].value_counts(normalize=True)
        pred = P.loc[mask].mean()
        for g in classes:
            rows.append({"dist_type": "BY_DIS", "dis_type": dis, "severity": sev, "age_band": "전체", "sido": "전체",
                         "job_group": g, "n_obs": n, "observed_ratio": rnd(obs.get(g, 0.0), 4),
                         "predicted_ratio": rnd(pred[g], 4)})

    # BY_AGE — 조건을 고정하고 연령대만 바꾼 가상 행을 만들어 예측한다
    profiles = _age_profiles(d)
    for dis, sev, sido in profiles:
        fake = pd.DataFrame({"dis": dis, "severity": sev, "sido": sido, "ageb": AGE_LABELS})
        Xf = design(pd.concat([d[FEATS].head(0), fake], ignore_index=True), columns=XA.columns)
        pf = lr.predict_proba(Xf)
        for i, ab in enumerate(AGE_LABELS):
            for j, g in enumerate(classes):
                rows.append({"dist_type": "BY_AGE", "dis_type": dis, "severity": sev, "age_band": ab, "sido": sido,
                             "job_group": g, "n_obs": None, "observed_ratio": None,
                             "predicted_ratio": rnd(pf[i, j], 4)})

    share = d.grp.value_counts(normalize=True)
    m = cv["model"]
    metrics = {"n": int(len(d)), "classes": len(classes), "cv": f"stratified {CV_SPLITS}-fold",
               "accuracy": m["accuracy"], "top2": m["top2"], "macro_f1": m["macro_f1"], "log_loss": m["log_loss"],
               "baseline": cv["baseline"], "hgb": cv["hgb"],
               "accuracy_gain_pp": rnd((m["accuracy"] - cv["baseline"]["accuracy"]) * 100, 1),
               "class_share": {k: rnd(v, 4) for k, v in share.items()}}
    params = {"rule_version": RULE_VERSION, "features": FEATS + ["dis x severity"], "dis_min_n": DIS_MIN_N,
              "group_min_n": GROUP_MIN_N, "age_bands": AGE_LABELS, "age_profiles": profiles, "cv_seed": CV_SEED,
              "note": "현재 취업 구조 설명용. 적합 직종 추천이 아니다"}
    return {"n_rows": int(len(d)), "metrics": metrics, "params": params, "rows": rows}
