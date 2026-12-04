"""KOSIS 연간 통계 이상 값 탐지 — 인위 오류를 넣어 학습한 분류 모델.

왜 이런 방식인가
    통계 원천에는 "이 값이 틀렸다"는 정답 표시가 없다. 그래서 정상으로 보이는 실제 계열에 흔한
    입력·처리 오류 7종을 일부러 넣어 정답을 만들고, 그 오류를 찾도록 분류 모델을 학습한다.
        x10 / x1000 / div10  — 단위·자릿수 착오(천 원↔원 등). 비율·점수 칸의 천 배는 10배로 바꾼다
        zero                 — 값 누락이 0 으로 들어감
        digit_swap           — 인접 자릿수 뒤바뀜(입력 오타)
        cell_mix             — 같은 표·같은 해 다른 칸 값이 들어감(칸 밀림)
        plus15               — 15% 정도의 작은 어긋남
    비교 기준: 전년 대비 변화율 규칙(건수·금액 ±50%, 비율·점수 ±20점), 비지도 Isolation Forest.

평가 방법 (과적합 방지)
    계열을 무작위로 1/3 떼어 평가 전용으로 두고, 나머지 2/3 계열에만 오류를 넣어 학습한다.
    평가 계열에는 학습과 다른 난수로 1% 오류를 넣어 5회 반복한다. 알림 비율(전체 평가 지점 중
    알림으로 올리는 비율)을 0.5%·1%·2% 로 고정했을 때의 탐지율(넣은 오류 중 잡은 비율)과
    알림 정확도(알림 중 실제 넣은 오류 비율)를 세 방법에 대해 같은 조건으로 잰다.

실제 운영
    전 계열로 다시 학습한 모델로 원자료(오류를 넣지 않은 값)에 점수를 매기고, 점수가
    MIN_SCORE 이상인 값(최대 ALERT_MAX 건)을 ana_anomaly_alert 에 올린다. 사람이 원천과 대조해
    review_status 를 남긴다. 값을 자동으로 고치지 않는다.

    왜 비율이 아니라 최소 점수인가
        평가에서 알림 비율을 고정한 것은 넣은 오류 비율(1%)을 알기 때문이다. 실제 원천은 오류가
        얼마나 있는지 모른다. 비율로 자르면 깨끗한 달에도 같은 수의 '의심 값'이 채워진다(대부분 정상).
        점수 기준이면 목록 크기가 실제로 의심할 값의 수를 따라간다 — 문제없는 달에는 목록이 거의 빈다.
        MIN_SCORE 0.3 은 평가에서 알림 비율 1% 와 같은 운영점이다(오류 1% 주입 평가 자료 기준
        점수 0.3 이상 = 알림 비율 약 1.0%, 탐지율 약 74%, 알림 정확도 약 71%). 점수 0.1~0.3 구간의
        실제 오류 비율은 5~12% 로, 이 구간을 올리면 목록 대부분이 정상 값이 된다.
        점수는 인위 오류로 학습한 확률이라 실제 오류 비율에 맞춰진 값은 아니다 — 검토 결과
        (review_status)가 쌓이면 다시 맞춘다. 평가 결과의 점수 구간별 실제 오류 비율은 실행마다
        metrics.score_bins 에, 이 기준의 평가 성능은 metrics.min_score_op 에 남는다.
        비율 칸이 0~100 밖인 값은 점수와 상관없이 올린다(정의상 틀린 값).

계열 정의와 보완
    - 계열 = (통계표, 분류값 1~4, 항목). 연간(prd_se='A') 숫자 값만, 5개 시점 이상 관측된 계열만 쓴다.
    - 순위표(RANK_TABLES): 분류값이 '1순위·2순위…' 인 표는 해마다 같은 순위에 다른 질병이 와서
      계열로 보면 구조적으로 튄다. 같은 표의 '질병코드' 항목으로 순위를 질병 코드로 바꿔 계열을
      다시 묶는다(그 해 상위 순위에서 빠진 질병은 시점이 비는 계열이 된다).
    - 작은 건수 하한(ABS_FLOOR): 인원·개수 단위 계열에서 직전 시점 대비 변화가 ABS_FLOOR 미만이면
      알림에서 뺀다(예: 시도별 안면장애 9→10명). 학습·평가에는 그대로 둔다.
    - 같은 표·같은 시점 알림 상한(PER_TABLE_YEAR_MAX): 표 하나가 특정 해에 통째로 어긋나면 그 표의
      모든 계열이 상위에 오른다. 대표 지점만 남기고 접힌 건수는 실행 요약(metrics.real)에 남긴다.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd

from analysis.common import rnd

RULE_VERSION = "2026-12-04"

KEY = ["tbl_id", "c1", "c2", "c3", "c4", "itm_id"]
MIN_POINTS = 5                     # 계열 최소 관측 시점 수
RATIO_UNITS = ("%", "점")          # 범위가 좁은 비율·점수 단위 — 로그 변환하지 않는다
COUNT_UNITS = ("명", "개")         # 작은 건수 하한을 적용하는 단위
ABS_FLOOR = 10                     # 건수 계열 알림 하한: 직전 대비 절대 변화가 이 값 미만이면 알림 제외

# 순위표 재묶음 — {통계표 ID: (순위가 들어 있는 분류 칸, 질병코드 항목명, 질병명 항목명)}
RANK_TABLES = {"DT_117102_A047": ("c1", "질병코드", "질병명")}
# 탐지 대상에서 아예 뺄 표(재묶음으로 해결되지 않는 표가 생기면 여기에 둔다)
EXCLUDE_TABLES: tuple = ()

FAULT_TYPES = ["x10", "x1000", "div10", "zero", "digit_swap", "cell_mix", "plus15"]
FEATS = ["z_self", "z_cross", "spike", "z_level", "out_range"]

# 평가·학습 설정 (오프라인 실험과 같은 값)
SPLIT_SEED = 99                    # 평가 계열 분할 난수
TRAIN_SEEDS = (11, 12, 13)         # 학습 자료 오류 주입 난수(3벌을 쌓는다)
TRAIN_RATE = 0.02                  # 학습 자료 오류 비율
EVAL_SEEDS = (0, 1, 2, 3, 4)       # 평가 반복 난수
EVAL_RATE = 0.01                   # 평가 자료 오류 비율
BUDGETS = (0.005, 0.01, 0.02)      # 비교할 알림 비율
MIN_SCORE = 0.3                    # 운영 알림 최소 점수 — 평가의 알림 비율 1% 운영점(위 설명)
SCORE_BINS = (0.0, 0.1, 0.2, 0.3, 0.5, 0.7, 1.0)   # 평가 자료에서 점수 구간별 실제 오류 비율을 볼 구간
ALERT_MAX = 500                    # 운영 알림 상한
PER_TABLE_YEAR_MAX = 20           # 같은 표·같은 시점 알림 상한 — 한 번의 원천 오류(표 전체가 한 해만 어긋남)가
                                  # 목록을 채우지 않게 대표 지점만 남기고 나머지 건수는 요약에 남긴다


# ---------------------------------------------------------------------------
# 1. 원천 → 계열
# ---------------------------------------------------------------------------
def regroup_rank_tables(k: pd.DataFrame) -> pd.DataFrame:
    """순위표의 순위 분류값을 질병 코드로 바꾼다. 원천 프레임을 바꾸지 않고 사본을 돌려준다.

    같은 (표, 순위, 나머지 분류값, 시점)의 '질병코드'·'질병명' 항목 행에서 코드·이름을 찾아
    숫자 항목 행의 순위 칸을 그 코드로 바꾼다. 코드를 못 찾은 행은 버린다(계열을 만들 수 없다).
    """
    if not RANK_TABLES:
        return k
    parts = [k[~k.tbl_id.isin(RANK_TABLES)]]
    for tbl, (rank_col, code_itm, name_itm) in RANK_TABLES.items():
        t = k[k.tbl_id == tbl]
        if t.empty:
            continue
        others = [c for c in ("c1", "c2", "c3", "c4") if c != rank_col]
        jk = [rank_col] + others + ["prd_de"]
        code = t[t.itm_nm == code_itm][jk + ["dt"]].rename(columns={"dt": "_code"})
        name = t[t.itm_nm == name_itm][jk + ["dt"]].rename(columns={"dt": "_name"})
        num = t[~t.itm_nm.isin([code_itm, name_itm])]
        num = num.merge(code, on=jk, how="inner").merge(name, on=jk, how="left")
        num[rank_col] = num["_code"].astype(str).str.slice(0, 24)
        num[rank_col + "_nm"] = num["_name"].fillna(num["_code"]).astype(str) + "(순위 재묶음)"
        parts.append(num.drop(columns=["_code", "_name"]))
    return pd.concat(parts, ignore_index=True)


def build_series(k: pd.DataFrame) -> pd.DataFrame:
    """원천 행 → 숫자 값·연도·계열 번호. MIN_POINTS 시점 이상 계열만, (계열, 연도) 순 정렬."""
    k = k[~k.tbl_id.isin(EXCLUDE_TABLES)]
    k = regroup_rank_tables(k)
    k = k.copy()
    k["x"] = pd.to_numeric(k.dt, errors="coerce")
    k = k.dropna(subset=["x"])
    k = k[k.prd_de.astype(str).str.fullmatch(r"\d{4}")]
    k["year"] = k.prd_de.astype(int)
    # 계열 번호는 키 정렬 순서로 매긴다 — 원천을 읽은 순서(DB·CSV)와 상관없이 같은 분할·같은 결과가 나오게
    k = k.sort_values(KEY + ["year"], kind="stable")
    k["sid"] = k.groupby(KEY, sort=True).ngroup()
    k["ratio_unit"] = k.unit_nm.isin(RATIO_UNITS)
    n_by = k.groupby("sid").year.transform("size")
    k = k[n_by >= MIN_POINTS].sort_values(["sid", "year"]).reset_index(drop=True)
    return k


# ---------------------------------------------------------------------------
# 2. 특징
# ---------------------------------------------------------------------------
def features(df: pd.DataFrame) -> pd.DataFrame:
    """지점마다 '평소와 얼마나 다른가'를 나타내는 특징 5개를 붙인다.

    z_self    직전 시점 대비 변화 ÷ 그 계열의 평소 변동폭(계열 안 |변화| 중앙값). 건수·금액은 log1p 변환 값
    z_cross   같은 표·같은 해 다른 계열의 변화(중앙값)를 뺀 변화 — 표 전체 개정·정의 변경은 오류가 아니다
    spike     튀었다 돌아오는 모양 — 앞뒤 변화의 부호가 반대이고 둘 다 클수록 크다
    z_level   계열 중앙 수준에서 떨어진 정도
    out_range 비율 칸이 0~100 밖(음수, % > 100)
    """
    df = df.copy()
    v = np.where(df.ratio_unit, df.x, np.log1p(df.x.clip(lower=0)))
    df["v"] = v
    g = df.groupby("sid").v
    df["d_prev"] = df.v - g.shift(1)
    df["d_next"] = g.shift(-1) - df.v
    floor = np.where(df.ratio_unit, 0.5, 0.02)       # 변동이 거의 없는 계열에서 0 으로 나누지 않게
    med_abs = df.groupby("sid").d_prev.transform(lambda s: s.abs().median())
    scale = np.maximum(med_abs.fillna(0), floor)
    df["z_self"] = df.d_prev / scale
    cs = df.groupby(["tbl_id", "year"]).d_prev.transform("median")
    df["z_cross"] = (df.d_prev - cs) / scale
    df["spike"] = np.where(df.d_next.notna(),
                           -np.sign(df.d_prev * df.d_next) * np.minimum(df.d_prev.abs(), df.d_next.abs()) / scale, 0)
    lvl = df.groupby("sid").v.transform("median")
    lsc = df.groupby("sid").v.transform(lambda s: (s - s.median()).abs().median())
    df["z_level"] = (df.v - lvl) / np.maximum(lsc, floor)
    df["out_range"] = (df.ratio_unit & ((df.x < 0) | ((df.unit_nm == "%") & (df.x > 100)))).astype(float)
    return df


def X_of(df: pd.DataFrame) -> pd.DataFrame:
    """모델 입력: 특징 5개(±50 로 자름) + 비율 단위 여부 + |직전 대비 변화|."""
    return df[FEATS].fillna(0).clip(-50, 50).assign(ratio=df.ratio_unit.astype(float),
                                                    absd=df.d_prev.abs().fillna(0))


def rule_score(df: pd.DataFrame) -> np.ndarray:
    """기준선 규칙 점수 — 건수·금액은 |log 변화|, 비율·점수는 |변화|를 같은 눈금(±20점 ≈ ±50%)으로. 범위 밖은 최상위."""
    s = np.where(df.ratio_unit, df.d_prev.abs() / 20 * np.log(1.5), df.d_prev.abs())
    return np.where(df.out_range > 0, 1e9, s)


# ---------------------------------------------------------------------------
# 3. 인위 오류 주입
# ---------------------------------------------------------------------------
def inject(df: pd.DataFrame, rate: float, rng: np.random.Generator) -> pd.DataFrame:
    """계열의 첫 시점을 뺀 지점 중 rate 비율에 오류 7종 중 하나를 넣는다. 넣은 종류는 inj 칸에."""
    df = df.copy()
    df["inj"] = ""
    first = df.groupby("sid").cumcount() == 0
    cand = df.index[~first]
    n = int(len(cand) * rate)
    if n == 0:
        return df
    pick = rng.choice(cand, n, replace=False)
    types = rng.choice(FAULT_TYPES, n)
    # 칸 밀림용: 같은 표·같은 해 지점 목록을 미리 만든다(지점마다 전체를 훑지 않게)
    pools = df.groupby(["tbl_id", "year"]).indices
    xs = df.x.to_numpy().copy()
    tbl = df.tbl_id.to_numpy(); yr = df.year.to_numpy(); sid = df.sid.to_numpy(); ratio = df.ratio_unit.to_numpy()
    inj = np.array([""] * len(df), dtype=object)
    pos = {ix: p for p, ix in enumerate(df.index)}
    for i, t in zip(pick, types):
        p = pos[i]
        x = xs[p]
        if t == "x10":
            y = x * 10
        elif t == "x1000":
            y = x * 10 if ratio[p] else x * 1000      # 비율 칸의 천 배는 비현실적 → 10배
        elif t == "div10":
            y = x / 10
        elif t == "zero":
            y = 0.0
        elif t == "digit_swap":
            s = list(str(int(abs(x)))) if abs(x) >= 10 else None
            if not s or len(set(s)) == 1:
                continue
            j = rng.integers(0, len(s) - 1)
            s[j], s[j + 1] = s[j + 1], s[j]
            y = float("".join(s))
            if y == x:
                continue
        elif t == "cell_mix":
            pool = [q for q in pools.get((tbl[p], yr[p]), []) if sid[q] != sid[p]]
            if not pool:
                continue
            y = xs[rng.choice(np.asarray(pool))]
            if abs(y - x) <= 0.05 * max(abs(x), 1):
                continue
        else:   # plus15
            y = x * 1.15
        xs[p] = y
        inj[p] = t
    df["x"] = xs
    df["inj"] = inj
    return df


# ---------------------------------------------------------------------------
# 4. 학습·평가
# ---------------------------------------------------------------------------
def _train(series: pd.DataFrame):
    from sklearn.ensemble import HistGradientBoostingClassifier
    parts = []
    for s in TRAIN_SEEDS:
        d_ = features(inject(series, TRAIN_RATE, np.random.default_rng(s)))
        parts.append(d_[d_.d_prev.notna()])
    tr = pd.concat(parts)
    return HistGradientBoostingClassifier(max_iter=300, learning_rate=0.08, random_state=0).fit(
        X_of(tr), (tr.inj != "").astype(int))


def evaluate(series: pd.DataFrame) -> dict:
    """계열 분리 평가 — 알림 비율별 탐지율·알림 정확도, 오류 종류별 탐지율(1% 기준)."""
    from sklearn.ensemble import IsolationForest
    sids = series.sid.unique().copy()
    np.random.default_rng(SPLIT_SEED).shuffle(sids)
    test_sids = set(sids[: len(sids) // 3])
    clf = _train(series[~series.sid.isin(test_sids)])
    test = series[series.sid.isin(test_sids)]
    rows, sup_scores, sup_inj = [], [], []
    for seed in EVAL_SEEDS:
        df = features(inject(test, EVAL_RATE, np.random.default_rng(seed)))
        ev = df.d_prev.notna().to_numpy()
        inj = (df.inj != "").to_numpy()
        X = X_of(df)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            iso = IsolationForest(n_estimators=300, random_state=0).fit(X[ev])
        scores = {"rule": rule_score(df), "iforest": -iso.score_samples(X),
                  "supervised": clf.predict_proba(X)[:, 1]}
        sup_scores.append(scores["supervised"][ev]); sup_inj.append(inj[ev])
        for name, sc in scores.items():
            sc = np.where(ev, sc, -np.inf)
            order = np.argsort(-sc, kind="stable")
            for b in BUDGETS:
                n = int(ev.sum() * b)
                a = np.zeros(len(df), bool); a[order[:n]] = True
                row = {"seed": seed, "method": name, "budget": b,
                       "recall": a[inj].mean() if inj.any() else np.nan,
                       "precision": a[inj].sum() / max(n, 1)}
                for t in FAULT_TYPES:
                    m_ = (df.inj == t).to_numpy()
                    row["rec_" + t] = a[m_].mean() if m_.any() else np.nan
                rows.append(row)
    R = pd.DataFrame(rows).groupby(["budget", "method"]).mean(numeric_only=True).drop(columns="seed")
    out = {"eval_series": len(test_sids), "train_series": int(len(sids) - len(test_sids)), "by_budget": {}}
    for (b, m), r in R.iterrows():
        out["by_budget"].setdefault(f"{b:g}", {})[m] = {"recall": rnd(r.recall, 3), "precision": rnd(r.precision, 3)}
    sup1 = R.loc[(EVAL_RATE, "supervised")] if (EVAL_RATE, "supervised") in R.index else None
    if sup1 is not None:
        out["by_fault_1pct"] = {t: rnd(sup1["rec_" + t], 3) for t in FAULT_TYPES}
    # 운영 기준(최소 점수)으로 잘랐을 때의 평가 성능과, 점수 구간별 실제 오류 비율(5회 합산)
    S = np.concatenate(sup_scores); I = np.concatenate(sup_inj)
    hit = S >= MIN_SCORE
    out["min_score_op"] = {"min_score": MIN_SCORE, "alert_rate": rnd(hit.mean(), 4),
                           "recall": rnd(I[hit].sum() / max(I.sum(), 1), 3),
                           "precision": rnd(I[hit].mean() if hit.any() else np.nan, 3)}
    bins = []
    for lo, hi in zip(SCORE_BINS[:-1], SCORE_BINS[1:]):
        m = (S >= lo) & ((S < hi) if hi < 1.0 else (S <= hi))
        bins.append({"from": lo, "to": hi, "points_per_run": rnd(m.sum() / len(EVAL_SEEDS), 1),
                     "error_ratio": rnd(I[m].mean() if m.any() else np.nan, 3)})
    out["score_bins"] = bins
    return out


# ---------------------------------------------------------------------------
# 5. 실제 값 점수·알림
# ---------------------------------------------------------------------------
def _reason(r) -> str:
    """알림 사유 한 줄 — 사람이 원천을 대조할 때 무엇을 볼지 알려 준다."""
    if r.out_range > 0:
        return "비율 범위(0~100) 밖"
    parts = []
    if pd.notna(r.prev) and r.prev != 0 and not r.ratio_unit:
        ratio = r.x / r.prev
        parts.append(f"직전 대비 {ratio:.2f}배" if ratio < 10 else f"직전 대비 {ratio:.0f}배")
    elif pd.notna(r.prev):
        parts.append(f"직전 대비 {r.x - r.prev:+.1f}{'점' if r.ratio_unit else ''}")
    if abs(r.z_self) >= 3 and abs(r.z_cross) >= 0.8 * abs(r.z_self):
        parts.append("같은 표 다른 계열은 변화 적음")
    if r.spike >= 3:
        parts.append("다음 시점에 원래 수준으로 돌아옴")
    if abs(r.z_level) >= 5:
        parts.append("계열 평소 수준에서 크게 벗어남")
    return ", ".join(parts)[:300] or "복합 특징"


def _label(r) -> str:
    names = [r.c1_nm, r.c2_nm, r.c3_nm, r.c4_nm, r.itm_nm]
    return " / ".join(str(n) for n in names if n not in (None, "") and str(n) != "nan")[:1000]


def score_real(series: pd.DataFrame, clf):
    """원자료 점수 → 알림 행 목록과 요약."""
    full = features(series)
    full["prev"] = full.groupby("sid").x.shift(1)
    full["prev_prd_de"] = full.groupby("sid").prd_de.shift(1)
    ev = full.d_prev.notna()
    full["score"] = np.where(ev, clf.predict_proba(X_of(full))[:, 1], np.nan)
    cand = full[ev].copy()
    small = cand.unit_nm.isin(COUNT_UNITS) & ((cand.x - cand.prev).abs() < ABS_FLOOR)
    n_eval = int(len(cand))
    cand = cand[~small]
    # 비율 칸이 0~100 밖인 값은 정의상 틀린 값이라 점수와 상관없이 올린다
    keep = (cand.score >= MIN_SCORE) | (cand.out_range > 0)
    below = int((~keep).sum())
    above = cand[keep].sort_values(["score", "sid", "year"], ascending=[False, True, True]).head(ALERT_MAX)
    # 같은 표·같은 시점은 점수 상위 PER_TABLE_YEAR_MAX 건만 남긴다. 접힌 건수는 표·시점별로 요약에 둔다.
    above = above.assign(_ty_rank=above.groupby(["tbl_id", "prd_de"]).cumcount())
    top = above[above._ty_rank < PER_TABLE_YEAR_MAX]
    ty = above.groupby(["tbl_id", "prd_de"]).size().sort_values(ascending=False)
    folded = [{"tbl_id": k[0], "prd_de": str(k[1]), "candidates": int(v), "folded": int(max(v - PER_TABLE_YEAR_MAX, 0))}
              for k, v in ty.head(10).items()]
    rows = []
    for rank, r in enumerate(top.itertuples(index=False), start=1):
        rows.append({"tbl_id": r.tbl_id, "tbl_nm": r.tbl_nm, "c1": r.c1, "c2": r.c2 or None,
                     "c3": r.c3 or None, "c4": r.c4 or None, "itm_id": r.itm_id, "series_label": _label(r),
                     "unit_nm": r.unit_nm or None, "prd_de": str(r.prd_de), "dt_value": float(r.x),
                     "prev_prd_de": str(r.prev_prd_de) if pd.notna(r.prev_prd_de) else None,
                     "prev_value": float(r.prev) if pd.notna(r.prev) else None,
                     "score": rnd(r.score, 6), "score_rank": rank, "reason": _reason(r)})
    # 규칙 기준선을 그대로 운영에 쓰면 원자료에서 얼마나 알림이 뜨는지(정상 변동 포함) — 비교용
    rule_hit = ((np.where(full.ratio_unit, full.d_prev.abs() > 20, full.d_prev.abs() > np.log(1.5)))
                | (full.out_range > 0))[ev]
    summary = {"eval_points": n_eval, "small_change_excluded": int(small.sum()), "below_min_score": below,
               "alerts": len(rows),
               "above_threshold": int(len(above)), "folded": int(len(above) - len(top)), "top_table_years": folded,
               "rule_alert_rate_raw": rnd(rule_hit.mean(), 4),
               "alert_tables": int(top.tbl_id.nunique()) if len(top) else 0}
    return rows, summary


def run(source) -> dict:
    series = build_series(source.frame)
    if series.sid.nunique() < 100:
        raise ValueError(f"계열이 너무 적다 ({series.sid.nunique()}개)")
    ev = evaluate(series)
    clf = _train(series)            # 운영 점수용 — 전 계열로 다시 학습
    rows, real = score_real(series, clf)
    sup = ev["by_budget"].get(f"{EVAL_RATE:g}", {})
    metrics = {"series": int(series.sid.nunique()), "points": int(len(series)),
               "tables": int(series.tbl_id.nunique()),
               "recall_1pct": sup.get("supervised", {}).get("recall"),
               "precision_1pct": sup.get("supervised", {}).get("precision"),
               **ev, "real": real}
    params = {"rule_version": RULE_VERSION, "min_points": MIN_POINTS, "fault_types": FAULT_TYPES,
              "split_seed": SPLIT_SEED, "train_seeds": list(TRAIN_SEEDS), "train_rate": TRAIN_RATE,
              "eval_seeds": list(EVAL_SEEDS), "eval_rate": EVAL_RATE, "budgets": list(BUDGETS),
              "min_score": MIN_SCORE, "alert_max": ALERT_MAX, "per_table_year_max": PER_TABLE_YEAR_MAX,
              "abs_floor": ABS_FLOOR,
              "count_units": list(COUNT_UNITS), "rank_tables": {k: list(v) for k, v in RANK_TABLES.items()},
              "exclude_tables": list(EXCLUDE_TABLES),
              "note": "원천 대조 후보 목록. 값을 자동으로 고치지 않는다"}
    return {"n_rows": int(len(series)), "metrics": metrics, "params": params, "rows": rows}
