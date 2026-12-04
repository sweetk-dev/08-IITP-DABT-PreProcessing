"""중증장애인 지원고용 훈련 중도 탈락 요인 — 이진 로지스틱 회귀.

자료: emp_dis_supported_emp (훈련생 1명 = 1행). 목표 변수는 train_result == '탈락'.
설명 변수 6개(모두 범주형):
    train_type  훈련구분 (원천 값 그대로)
    dis         장애유형 — 상위 6개 유형, 나머지는 '기타'
    edu         학력 — 원천 18종을 7개 묶음으로
    ind         훈련 산업(대분류) — 상위 9개 산업, 나머지는 '기타산업'. 이름은 첫 낱말로 줄인다
    ageb        연령대 — ~24, 25-29, 30-34, 35-39, 40-49, 50~
    gender      성별 (빈 값은 최빈 값)
장애정도는 거의 모두 중증이라(실측 96%) 변별력이 없어 넣지 않는다.

두 단계로 나눈다.
  1) 해석용 적합 — 전체 자료로 로지스틱 회귀를 적합해 범주별 오즈비·95% 신뢰구간·유의확률을 낸다.
     요인마다 가장 많은 범주를 기준 범주로 둔다(오즈비 1). 결과는 ana_dropout_factor.
  2) 예측력 점검 — 반복 층화 5겹 교차검증(5겹 × 20회)으로 AUC·PR-AUC·Brier 를 낸다.
     탈락자가 적어(약 5%) 예측력은 낮은 편이다. 이 값은 "개인별 탈락을 미리 맞히는 용도로
     쓰지 않는다"는 판단의 근거로 남기며, 모델은 요인 해석에만 쓴다.

주의 — 요인 29개 안팎을 함께 보므로 유의확률 0.05 아래가 1~2개는 우연히 나올 수 있다.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd

from analysis.common import rnd

# 범주 묶음 규칙 — 바꾸면 RULE_VERSION 을 올린다(ana_model_run.params 에 남아 결과 비교 기준이 된다).
RULE_VERSION = "2026-12-04"

DIS_KEEP = ("지적장애", "정신장애", "자폐성장애", "지체장애", "청각장애", "뇌병변장애")

EDU_MAP = {
    "무학": "중졸이하", "초등졸업": "중졸이하", "중학졸업": "중졸이하", "특수중졸업": "중졸이하",
    "고교중퇴": "고교중퇴", "특수학교 고교중퇴": "고교중퇴",
    "고교재학": "고교재학", "특수학교 고교재학": "고교재학",
    "고교졸업": "고교졸업", "특수학교 고교졸업": "특수학교졸업",
    "초대졸업": "대졸이상", "대학교졸업": "대졸이상", "대학원(석사)졸업": "대졸이상",
    "초대중퇴": "대학중퇴·재학", "대학교중퇴": "대학중퇴·재학", "초대재학": "대학중퇴·재학", "대학교재학": "대학중퇴·재학",
}
EDU_DEFAULT = "고교졸업"   # 묶음 표에 없는 학력(빈 값 포함)은 최빈 범주로 둔다

IND_KEEP = (
    "제조업", "보건업 및 사회복지 서비스업", "공공 행정, 국방 및 사회보장 행정", "도매 및 소매업",
    "숙박 및 음식점업", "사업시설 관리, 사업 지원 및 임대 서비스업", "교육 서비스업",
    "협회 및 단체, 수리 및 기타 개인 서비스업", "예술, 스포츠 및 여가관련 서비스업",
)

AGE_BINS = [0, 24, 29, 34, 39, 49, 120]
AGE_LABELS = ["~24", "25-29", "30-34", "35-39", "40-49", "50~"]

FACTORS = ["train_type", "dis", "edu", "ind", "ageb", "gender"]
FACTOR_NAMES = {"train_type": "훈련구분", "dis": "장애유형", "edu": "학력", "ind": "훈련 산업",
                "ageb": "연령대", "gender": "성별"}

CV_SPLITS, CV_REPEATS, CV_SEED = 5, 20, 42


def prepare(d: pd.DataFrame) -> pd.DataFrame:
    """원천 행 → 목표 변수 y 와 범주 묶음 칸. 원천 표를 바꾸지 않고 사본을 돌려준다."""
    d = d.copy()
    d = d[d.train_result.isin(["수료", "탈락"])]           # 결과가 정해진 훈련생만
    d = d[pd.to_numeric(d.age, errors="coerce").notna()]
    d["age"] = d.age.astype(float)
    d["y"] = (d.train_result == "탈락").astype(int)
    d["dis"] = d.disability_type.where(d.disability_type.isin(DIS_KEEP), "기타").str.replace("장애", "", regex=False)
    d["edu"] = d.education.map(EDU_MAP).fillna(EDU_DEFAULT)
    ind = d.industry_major.where(d.industry_major.isin(IND_KEEP), "기타산업").fillna("기타산업")
    # 긴 산업명은 첫 낱말로 줄인다: '공공 행정, 국방 및 …' → '공공 행정', '숙박 및 음식점업' → '숙박'
    d["ind"] = ind.str.split(",").str[0].str.split(" 및").str[0]
    d["ageb"] = pd.cut(d.age, AGE_BINS, labels=AGE_LABELS).astype(str)
    d["gender"] = d.gender.fillna(d.gender.mode().iat[0] if d.gender.notna().any() else "남자")
    d["train_type"] = d.train_type.fillna("미상")
    # 교차검증 분할이 원천을 읽은 순서에 따라 달라지지 않게 모델에 쓰는 칸으로 정렬한다
    d = d.sort_values(FACTORS + ["age", "y"], kind="stable")
    return d.reset_index(drop=True)


def reference_levels(d: pd.DataFrame) -> dict:
    """요인별 기준 범주 = 가장 많은 범주(동률이면 이름순 앞)."""
    out = {}
    for c in FACTORS:
        vc = d[c].value_counts()
        out[c] = sorted(vc[vc == vc.max()].index)[0]
    return out


def _design(d: pd.DataFrame, ref: dict):
    """기준 범주를 뺀 0/1 칸과 (칸 이름 → (요인, 범주)) 대응표."""
    cols, names = {}, {}
    for c in FACTORS:
        for lv in sorted(d[c].unique()):
            if lv == ref[c]:
                continue
            key = f"{c}={lv}"
            cols[key] = (d[c] == lv).astype(float)
            names[key] = (c, lv)
    return pd.DataFrame(cols, index=d.index), names


def fit_odds_ratios(d: pd.DataFrame, ref: dict):
    """전체 자료 적합 → 범주별 오즈비 행 목록과 적합 요약."""
    import statsmodels.api as sm
    X, names = _design(d, ref)
    Xc = sm.add_constant(X, has_constant="add")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            res = sm.Logit(d.y, Xc).fit(disp=0, maxiter=200)
        except Exception:   # noqa: BLE001 — 뉴턴법이 특이행렬로 멈추면 준뉴턴법으로 다시
            res = sm.Logit(d.y, Xc).fit(disp=0, maxiter=500, method="bfgs")
    ci = res.conf_int()
    rows = []
    for c in FACTORS:
        grp = d.groupby(c).y.agg(["size", "sum"])
        for lv in sorted(d[c].unique()):
            base = {"factor_cd": c, "factor_nm": FACTOR_NAMES[c], "category_nm": str(lv),
                    "ref_category_nm": str(ref[c]), "n_obs": int(grp.loc[lv, "size"]),
                    "n_events": int(grp.loc[lv, "sum"])}
            if lv == ref[c]:
                rows.append({**base, "is_reference": "Y", "odds_ratio": 1.0,
                             "ci_low": None, "ci_high": None, "p_value": None})
                continue
            key = f"{c}={lv}"
            rows.append({**base, "is_reference": "N",
                         "odds_ratio": rnd(np.exp(res.params[key]), 4),
                         "ci_low": rnd(np.exp(ci.loc[key, 0]), 4),
                         "ci_high": rnd(np.exp(ci.loc[key, 1]), 4),
                         "p_value": rnd(res.pvalues[key], 6)})
    summary = {"pseudo_r2": rnd(res.prsquared, 4), "llr_pvalue": float(f"{float(res.llr_pvalue):.3g}"),
               "n_params": int(len(res.params))}
    return rows, summary


def cross_validate(d: pd.DataFrame) -> dict:
    """반복 층화 5겹 교차검증 예측력.

    - AUC·PR-AUC: 클래스 가중(balanced) 로지스틱 회귀의 점수로 잰다(탈락이 드물어 가중을 준다).
    - Brier: 가중 없는 모델의 확률로 재고, 학습 자료 평균 탈락률을 그대로 쓰는 기준선과 비교한다.
    - 연령은 교차검증에서 연령대 대신 표준화한 연속값으로 넣는다(해석용 적합과 다른 점).
    """
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score
    from sklearn.model_selection import RepeatedStratifiedKFold

    X = pd.get_dummies(d[FACTORS], drop_first=True).astype(float)
    X["age"] = (d.age - d.age.mean()) / (d.age.std() or 1.0)
    X = X.drop(columns=[c for c in X if c.startswith("ageb_")])
    y = d.y.values
    cv = RepeatedStratifiedKFold(n_splits=CV_SPLITS, n_repeats=CV_REPEATS, random_state=CV_SEED)
    res = []
    for tr, te in cv.split(X, y):
        if y[te].sum() == 0 or y[tr].sum() == 0:
            continue
        clf = LogisticRegression(C=1.0, class_weight="balanced", max_iter=2000).fit(X.iloc[tr], y[tr])
        p = clf.predict_proba(X.iloc[te])[:, 1]
        clf2 = LogisticRegression(C=1.0, max_iter=2000).fit(X.iloc[tr], y[tr])
        p2 = clf2.predict_proba(X.iloc[te])[:, 1]
        res.append((roc_auc_score(y[te], p), average_precision_score(y[te], p),
                    brier_score_loss(y[te], p2), brier_score_loss(y[te], np.full(len(te), y[tr].mean()))))
    r = np.array(res)
    return {"cv": f"repeated stratified {CV_SPLITS}-fold x {CV_REPEATS}", "folds": int(len(r)),
            "auc": rnd(r[:, 0].mean(), 3), "auc_sd": rnd(r[:, 0].std(), 3),
            "pr_auc": rnd(r[:, 1].mean(), 3), "pr_auc_baseline": rnd(y.mean(), 3),
            "brier": rnd(r[:, 2].mean(), 4), "brier_baseline": rnd(r[:, 3].mean(), 4)}


def run(source) -> dict:
    """모델 실행 → {'n_rows', 'metrics', 'params', 'rows'}. rows 는 ana_dropout_factor 적재용."""
    d = prepare(source.frame)
    if d.y.sum() < 10 or (len(d) - d.y.sum()) < 10:
        raise ValueError(f"탈락·수료 건수가 너무 적어 적합할 수 없다 (전체 {len(d)}, 탈락 {int(d.y.sum())})")
    ref = reference_levels(d)
    rows, fit_summary = fit_odds_ratios(d, ref)
    metrics = {"n": int(len(d)), "events": int(d.y.sum()), "base_rate": rnd(d.y.mean(), 4),
               **cross_validate(d), **fit_summary}
    params = {"rule_version": RULE_VERSION, "reference": ref, "factors": FACTORS,
              "dis_keep": list(DIS_KEEP), "age_bins": AGE_LABELS, "cv_seed": CV_SEED,
              "note": "요인 해석용. 개인별 예측에 쓰지 않는다"}
    return {"n_rows": int(len(d)), "metrics": metrics, "params": params, "rows": rows}
