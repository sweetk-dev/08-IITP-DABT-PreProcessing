"""분석 모듈(analysis/) 시험.

단위 시험은 합성 자료로 돌아 DB·원천 파일이 필요 없다.
    - 범주 묶음 규칙, 기준 범주, 오즈비 방향(효과를 심은 합성 자료에서 되찾는가)
    - 직종군 묶음, 소수 묶음 제외, 비율 합 = 1
    - 이상 탐지: 순위표 재묶음, 계열 조건, 읽는 순서와 무관한 결과, 오류 주입 재현성,
      작은 건수 하한, 같은 표·시점 알림 상한, 사유 문구, 심은 오류를 상위에서 찾는가
    - 실행기: CSV 원천 전체 흐름, 한 모델 실패 시 일부 실패(종료 코드 2)
DB 시험(AnalysisStoreDbTests)은 ITEST_DB_URL 이 있을 때만 돈다(DB_URL 만 있으면 건너뜀).
대상 DB 에 01-IITP-DABT-Database v1.20.0(analysis_ml_v1200.sql)이 적용돼 있어야 한다.
시험용 스키마(itest_ana)에 결과 표를 복제해 쓰고 끝나면 지운다 — public 의 결과 표는 건드리지 않는다.

분석 의존성(requirements-analysis.txt)이 없는 환경에서는 전부 건너뛴다.
"""
from __future__ import annotations

import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

ITEST_URL = os.getenv('ITEST_DB_URL') or None

try:
    import numpy as np
    import pandas as pd
    import sklearn  # noqa: F401
    import statsmodels  # noqa: F401
    HAVE_DEPS = True
except ImportError:   # 수집 배치 가상환경에는 분석 의존성이 없다
    HAVE_DEPS = False


# ---------------------------------------------------------------------------
# 합성 자료
# ---------------------------------------------------------------------------
def synth_supported(n=3000, seed=0):
    """지원고용 훈련생 합성 자료 — '고교중퇴'는 탈락 오즈를 약 7배(로그 오즈 +2.0)로 심는다."""
    rng = np.random.default_rng(seed)
    edu = rng.choice(['고교졸업', '고교중퇴', '중학졸업', '대학교졸업', '특수학교 고교졸업'], n, p=[.6, .1, .1, .1, .1])
    dis = rng.choice(['지적장애', '자폐성장애', '지체장애', '정신장애', '안면장애'], n, p=[.6, .15, .1, .1, .05])
    ind = rng.choice(['제조업', '숙박 및 음식점업', '공공 행정, 국방 및 사회보장 행정', '광업'], n, p=[.5, .2, .2, .1])
    age = rng.integers(18, 60, n)
    logit = -3.0 + 2.0 * (edu == '고교중퇴')
    y = rng.random(n) < 1 / (1 + np.exp(-logit))
    return pd.DataFrame({'year': 2026, 'train_type': rng.choice(['지원고용', '중증맞춤'], n, p=[.8, .2]),
                         'industry_major': ind, 'gender': rng.choice(['남자', '여자', None], n, p=[.6, .38, .02]),
                         'disability_type': dis, 'education': edu, 'age': age,
                         'train_result': np.where(y, '탈락', '수료')})


def synth_employment(n=6000, seed=1):
    rng = np.random.default_rng(seed)
    dis = rng.choice(['지적장애', '지체장애', '시각장애', '청각장애', '안면장애'], n, p=[.4, .3, .15, .14, .01])
    sev = rng.choice(['중증', '경증'], n)
    job = np.where(dis == '시각장애', '보건·의료직',
                   rng.choice(['청소 및 기타 개인서비스직', '경영·행정·사무직', '제조 단순 종사자', '경호·경비직'], n))
    return pd.DataFrame({'work_region': rng.choice(['서울 강남구', '경기 수원시', '세종특별자치시'], n),
                         'job_category': job, 'age': rng.integers(18, 75, n), 'disability_type': dis, 'severity': sev})


def synth_kosis(n_series=160, years=range(2015, 2024), seed=2, plant=None):
    """KOSIS 원천 합성 — 표 4개, 계열마다 완만한 추세. plant=(행 번호 목록)이면 그 계열 2020년 값을 10배로."""
    rng = np.random.default_rng(seed)
    rows = []
    for s in range(n_series):
        tbl = f'DT_T{s % 4}'
        unit = '%' if s % 4 == 3 else '명'
        base = rng.uniform(20, 80) if unit == '%' else rng.uniform(500, 50000)
        for i, y in enumerate(years):
            v = base * (1 + 0.02 * i) * rng.normal(1, 0.01)
            if plant and s in plant and y == 2020:
                v *= 10 if unit == '명' else 1
                if unit == '%':
                    v = 150.0
            rows.append({'tbl_id': tbl, 'tbl_nm': f'시험표{s % 4}', 'c1': f'A{s:03d}', 'c2': '', 'c3': '', 'c4': '',
                         'c1_nm': f'분류{s}', 'c2_nm': '', 'c3_nm': '', 'c4_nm': '', 'itm_id': 'T1',
                         'itm_nm': '인원' if unit == '명' else '비율', 'unit_nm': unit, 'prd_se': 'A',
                         'prd_de': str(y), 'dt': f'{v:.1f}' if unit == '%' else str(int(round(v)))})
    return pd.DataFrame(rows)


def src(frame, tables='t', note=''):
    from analysis.data import Source
    return Source(frame, tables, None, note)


# ---------------------------------------------------------------------------
@unittest.skipUnless(HAVE_DEPS, '분석 의존성 없음(requirements-analysis.txt)')
class DropoutTests(unittest.TestCase):
    def test_prepare_groups(self):
        from analysis import dropout
        d = dropout.prepare(synth_supported(200))
        self.assertTrue(set(d.edu) <= {'고교졸업', '고교중퇴', '중졸이하', '대졸이상', '특수학교졸업'})
        self.assertIn('기타', set(d.dis))                # 안면장애 → 기타
        self.assertTrue({'공공 행정', '숙박', '기타산업'} <= set(d.ind))   # 이름 줄임, 목록 밖 → 기타산업
        self.assertFalse(d.gender.isna().any())
        self.assertTrue(set(d.ageb) <= set(dropout.AGE_LABELS))

    def test_planted_effect_recovered(self):
        from analysis import dropout
        r = dropout.run(src(synth_supported()))
        edu = {x['category_nm']: x for x in r['rows'] if x['factor_cd'] == 'edu'}
        self.assertEqual(edu['고교졸업']['is_reference'], 'Y')
        self.assertEqual(edu['고교졸업']['odds_ratio'], 1.0)
        self.assertGreater(edu['고교중퇴']['odds_ratio'], 2.5)
        self.assertLess(edu['고교중퇴']['p_value'], 0.01)
        self.assertLess(edu['고교중퇴']['ci_low'], edu['고교중퇴']['odds_ratio'])
        # 요인마다 기준 범주 1행
        for f in dropout.FACTORS:
            self.assertEqual(sum(1 for x in r['rows'] if x['factor_cd'] == f and x['is_reference'] == 'Y'), 1)
        self.assertEqual(sum(x['n_obs'] for x in r['rows'] if x['factor_cd'] == 'edu'), r['n_rows'])
        self.assertGreater(r['metrics']['auc'], 0.55)
        self.assertEqual(r['metrics']['folds'], 100)

    def test_order_independent(self):
        from analysis import dropout
        d = synth_supported(1500)
        a = dropout.run(src(d))['metrics']['auc']
        b = dropout.run(src(d.sample(frac=1, random_state=5)))['metrics']['auc']
        self.assertEqual(a, b)

    def test_too_few_events(self):
        from analysis import dropout
        d = synth_supported(300)
        d['train_result'] = '수료'
        with self.assertRaises(ValueError):
            dropout.run(src(d))


@unittest.skipUnless(HAVE_DEPS, '분석 의존성 없음(requirements-analysis.txt)')
class JobGroupTests(unittest.TestCase):
    def test_job_group_rules(self):
        from analysis.jobgroup import job_group
        self.assertEqual(job_group('경호·경비직'), '경호·경비')
        self.assertEqual(job_group('식품 가공 생산직'), '제조·생산')
        self.assertEqual(job_group('농림어업직'), '건설·농림·연구 등')

    def test_run_shapes(self):
        from analysis import jobgroup
        r = jobgroup.run(src(synth_employment()))
        R = pd.DataFrame(r['rows'])
        dis = R[R.dist_type == 'BY_DIS']
        # 소수 장애유형(안면 1%)은 '기타'로 묶이고, 묶음별 비율 합 = 1
        self.assertNotIn('안면장애', set(dis.dis_type))
        for _, g in dis.groupby(['dis_type', 'severity']):
            self.assertAlmostEqual(g.observed_ratio.sum(), 1.0, places=2)
            self.assertAlmostEqual(g.predicted_ratio.sum(), 1.0, places=2)
            self.assertTrue((g.n_obs >= jobgroup.GROUP_MIN_N).all())
        self.assertIn(('전체', '전체'), set(zip(dis.dis_type, dis.severity)))
        age = R[R.dist_type == 'BY_AGE']
        self.assertEqual(age.groupby(['dis_type', 'severity']).age_band.nunique().max(), len(jobgroup.AGE_LABELS))
        for _, g in age.groupby(['dis_type', 'severity', 'age_band']):
            self.assertAlmostEqual(g.predicted_ratio.sum(), 1.0, places=2)
        self.assertTrue(age.observed_ratio.isna().all())
        # 시각장애에 심은 직종 쏠림이 관측·예측 모두에 보인다
        v = dis[(dis.dis_type == '시각장애') & (dis.job_group == '복지·보건·돌봄·교육')]
        self.assertTrue((v.observed_ratio > 0.9).all() and (v.predicted_ratio > 0.8).all())
        self.assertGreater(r['metrics']['accuracy'], r['metrics']['baseline']['accuracy'])


@unittest.skipUnless(HAVE_DEPS, '분석 의존성 없음(requirements-analysis.txt)')
class AnomalyTests(unittest.TestCase):
    def test_build_series_filters(self):
        from analysis import anomaly as A
        k = synth_kosis(8)
        k.loc[0, 'dt'] = '-'                                  # 기호 → 빠짐
        short = k[(k.c1 == 'A001') & (k.prd_de.astype(int) <= 2018)]
        k = pd.concat([k[k.c1 != 'A001'], short])             # 4개 시점 계열 → 빠짐
        s = A.build_series(k)
        self.assertNotIn('A001', set(s.c1))
        self.assertEqual(len(s[(s.c1 == 'A000')]), 8)
        self.assertTrue((s.groupby('sid').year.apply(lambda y: y.is_monotonic_increasing)).all())

    def test_order_independent_series(self):
        from analysis import anomaly as A
        k = synth_kosis(40)
        a = A.build_series(k)[['sid', 'c1', 'year', 'x']].reset_index(drop=True)
        b = A.build_series(k.sample(frac=1, random_state=3))[['sid', 'c1', 'year', 'x']].reset_index(drop=True)
        pd.testing.assert_frame_equal(a, b)

    def test_regroup_rank_table(self):
        from analysis import anomaly as A
        rows = []
        for y, (r1, r2) in {2019: ('K02', 'J20'), 2020: ('J20', 'K02')}.items():
            for rank, code in (('R1', r1), ('R2', r2)):
                for itm, dt in (('질병코드', code), ('질병명', '병' + code), ('진료비', '100' if code == 'K02' else '200')):
                    rows.append({'tbl_id': 'DT_117102_A047', 'tbl_nm': '순위표', 'c1': rank, 'c2': '지체', 'c3': '',
                                 'c4': '', 'c1_nm': rank, 'c2_nm': '지체', 'c3_nm': '', 'c4_nm': '', 'itm_id': itm,
                                 'itm_nm': itm, 'unit_nm': '원', 'prd_se': 'A', 'prd_de': str(y), 'dt': dt})
        out = A.regroup_rank_tables(pd.DataFrame(rows))
        self.assertEqual(set(out.itm_nm), {'진료비'})
        self.assertEqual(sorted(out[out.c1 == 'K02'].dt), ['100', '100'])    # 순위가 바뀌어도 같은 계열
        self.assertTrue(out.c1_nm.str.contains('순위 재묶음').all())

    def test_inject_reproducible(self):
        from analysis import anomaly as A
        s = A.build_series(synth_kosis(60))
        a = A.inject(s, 0.05, np.random.default_rng(7))
        b = A.inject(s, 0.05, np.random.default_rng(7))
        pd.testing.assert_series_equal(a.x, b.x)
        self.assertGreater((a.inj != '').sum(), 0)
        self.assertTrue(set(a.inj) - {''} <= set(A.FAULT_TYPES))
        first = a.groupby('sid').cumcount() == 0
        self.assertTrue((a.inj[first] == '').all())          # 계열 첫 시점에는 넣지 않는다
        ratio_x1000 = a[(a.inj == 'x1000') & a.ratio_unit]
        orig = s.loc[ratio_x1000.index, 'x']
        np.testing.assert_allclose(ratio_x1000.x, orig * 10)  # 비율 칸의 천 배는 10배

    def test_planted_errors_rank_top_and_rules(self):
        from analysis import anomaly as A
        plant = {5, 13, 22, 31}            # 5·13 은 명(10배), 31 은 %(150 → 범위 밖), 22 는 명
        r = A.run(src(synth_kosis(160, plant=plant)))
        rows = pd.DataFrame(r['rows'])
        top = rows.head(8)
        planted = {f'A{s:03d}' for s in plant}
        hit = top[(top.c1.isin(planted)) & (top.prd_de == '2020')]
        self.assertGreaterEqual(len(hit), 3)
        self.assertIn('비율 범위(0~100) 밖', set(rows[rows.c1 == 'A031'].reason))
        self.assertEqual(list(rows.score_rank), list(range(1, len(rows) + 1)))
        self.assertTrue((rows.score.diff().dropna() <= 1e-12).all())
        self.assertIsNotNone(r['metrics']['recall_1pct'])
        op = r['metrics']['min_score_op']
        self.assertEqual(op['min_score'], A.MIN_SCORE)
        self.assertEqual(len(r['metrics']['score_bins']), len(A.SCORE_BINS) - 1)
        self.assertTrue(((rows.score >= A.MIN_SCORE) | (rows.reason == '비율 범위(0~100) 밖')).all())

    def test_small_count_floor_and_table_year_cap(self):
        from analysis import anomaly as A

        class Const:   # 모든 지점 같은 점수 — 거르는 규칙만 시험
            def predict_proba(self, X):
                return np.tile([0.0, 1.0], (len(X), 1))

        k = synth_kosis(40)
        k.loc[k.tbl_id == 'DT_T0', 'dt'] = '5'                # DT_T0 은 늘 5명 → 변화 0 → 하한에 걸림
        s = A.build_series(k)
        old = (A.MIN_SCORE, A.PER_TABLE_YEAR_MAX)
        try:
            A.MIN_SCORE, A.PER_TABLE_YEAR_MAX = 0.0, 3
            rows, summ = A.score_real(s, Const())
        finally:
            A.MIN_SCORE, A.PER_TABLE_YEAR_MAX = old
        R = pd.DataFrame(rows)
        self.assertNotIn('DT_T0', set(R.tbl_id))
        self.assertGreater(summ['small_change_excluded'], 0)
        self.assertLessEqual(R.groupby(['tbl_id', 'prd_de']).size().max(), 3)
        self.assertEqual(summ['folded'], summ['above_threshold'] - summ['alerts'])

    def test_min_score_cut(self):
        """점수가 최소 점수 미만인 값은 알림에 오르지 않고, 건수는 요약에 남는다."""
        from analysis import anomaly as A

        class Half:   # 계열 번호가 짝수면 0.9, 홀수면 0.1 — 최소 점수 0.3 경계 양쪽
            def __init__(self, s): self.s = s
            def predict_proba(self, X):
                p = np.where(self.s.sid.to_numpy() % 2 == 0, 0.9, 0.1)
                return np.column_stack([1 - p, p])

        s = A.build_series(synth_kosis(60))
        rows, summ = A.score_real(s, Half(A.features(s)))
        R = pd.DataFrame(rows)
        self.assertTrue((R.score >= A.MIN_SCORE).all())
        self.assertGreater(summ['below_min_score'], 0)
        self.assertEqual(set(R.score.round(1)), {0.9})

    def test_reason_text(self):
        from analysis import anomaly as A
        r = pd.Series({'out_range': 0.0, 'prev': 100.0, 'x': 1000.0, 'ratio_unit': False, 'z_self': 10.0,
                       'z_cross': 9.5, 'spike': 4.0, 'z_level': 6.0})
        t = A._reason(r)
        self.assertIn('10배', t)
        self.assertIn('같은 표 다른 계열은 변화 적음', t)
        self.assertIn('원래 수준', t)


@unittest.skipUnless(HAVE_DEPS, '분석 의존성 없음(requirements-analysis.txt)')
class RunnerCsvTests(unittest.TestCase):
    def test_csv_end_to_end_and_partial(self):
        import json
        from analysis import ALL_MODELS, runner
        with tempfile.TemporaryDirectory() as d:
            synth_supported().to_csv(os.path.join(d, 'supported_emp.csv'), index=False)
            synth_employment().to_csv(os.path.join(d, 'employment_info.csv'), index=False)
            synth_kosis(160).to_csv(os.path.join(d, 'kosis_origin.csv'), index=False)
            out = os.path.join(d, 'out')
            self.assertEqual(runner.run(ALL_MODELS, csv_dir=d, out_dir=out, write_db=False, record=False), 0)
            for m in ALL_MODELS:
                doc = json.load(open(os.path.join(out, f'{m}.json'), encoding='utf-8'))
                self.assertEqual(doc['model_cd'], m)
                self.assertIn('metrics', doc)
                if m != 'KOSIS_ANOMALY':     # 오류를 심지 않은 통계는 알림이 0건일 수 있다(최소 점수 기준)
                    self.assertTrue(doc['rows'])
            os.remove(os.path.join(d, 'kosis_origin.csv'))       # 한 모델 원천 없음 → 일부 실패
            self.assertEqual(runner.run(ALL_MODELS, csv_dir=d, out_dir=out, write_db=False, record=False), 2)


class AnalysisWiringTests(unittest.TestCase):
    """분석 의존성 없이도 도는 연결 확인 — 배치 기록 작업 이름, 버전 읽기."""

    def test_job_label_and_version(self):
        import re
        import ops_alert
        self.assertEqual(ops_alert.JOB_LABELS['ANA_ML'], '데이터 분석 모델 학습(머신러닝)')
        src_text = open(os.path.join(ROOT, 'main.py'), encoding='utf-8').read()
        ver = re.search(r'^__version__\s*=\s*"([^"]+)"', src_text, re.M).group(1)
        # common 은 numpy 를 임포트하므로 같은 규칙을 여기서 직접 확인한다
        self.assertRegex(ver, r'^\d+\.\d+\.\d+$')
        if HAVE_DEPS:
            from analysis.common import module_version
            self.assertEqual(module_version(), ver)


# ---------------------------------------------------------------------------
# 실행 여부는 ITEST_DB_URL 하나로 정한다(test_itest_db_guard 의 규칙). 분석 의존성이 없으면 setUpClass 에서 건너뛴다.
@unittest.skipUnless(ITEST_URL, 'ITEST_DB_URL 미설정 — DB 통합 테스트 생략')
class AnalysisStoreDbTests(unittest.TestCase):
    """결과 적재·검토 상태 이어 받기. itest_ana 스키마에 결과 표를 복제해 그곳에만 쓴다."""
    SCHEMA = 'itest_ana'

    @classmethod
    def setUpClass(cls):
        if not HAVE_DEPS:
            raise unittest.SkipTest('분석 의존성 없음(requirements-analysis.txt)')
        from sqlalchemy import create_engine, text
        cls.text = staticmethod(text)
        admin = create_engine(ITEST_URL)
        with admin.begin() as c:
            c.execute(text(f'DROP SCHEMA IF EXISTS {cls.SCHEMA} CASCADE'))
            c.execute(text(f'CREATE SCHEMA {cls.SCHEMA}'))
            for t in ('ana_model_run', 'ana_dropout_factor', 'ana_job_group_dist', 'ana_anomaly_alert'):
                c.execute(text(f'CREATE TABLE {cls.SCHEMA}.{t} (LIKE public.{t} INCLUDING ALL)'))
        admin.dispose()
        cls.engine = create_engine(ITEST_URL, connect_args={'options': f'-c search_path={cls.SCHEMA}'})

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()
        from sqlalchemy import create_engine
        admin = create_engine(ITEST_URL)
        with admin.begin() as c:
            c.execute(cls.text(f'DROP SCHEMA IF EXISTS {cls.SCHEMA} CASCADE'))
        admin.dispose()

    def test_save_and_carry_review(self):
        from analysis import ANOMALY, DROPOUT, store
        from analysis.common import now_kst
        s = src(None, 'stats_kosis_origin_data', '시험')
        alert = {'tbl_id': 'DT_X', 'tbl_nm': '표', 'c1': 'A', 'c2': None, 'c3': None, 'c4': None, 'itm_id': 'T1',
                 'series_label': '분류', 'unit_nm': '명', 'prd_de': '2020', 'dt_value': 1000.0,
                 'prev_prd_de': '2019', 'prev_value': 100.0, 'score': 0.9, 'score_rank': 1, 'reason': '직전 대비 10배'}
        res = {'n_rows': 10, 'metrics': {'recall_1pct': 0.7}, 'params': {'x': 1}, 'rows': [alert]}
        t = now_kst()
        a = store.save_success(self.engine, ANOMALY, '9.9.9', s, res, t, t)
        with self.engine.begin() as c:
            c.execute(self.text("UPDATE ana_anomaly_alert SET review_status='NORMAL', review_note='원천 확인', "
                                "reviewed_by='검토자' WHERE run_id=:r"), {'r': a['run_id']})
        b = store.save_success(self.engine, ANOMALY, '9.9.9', s, res, t, t)
        self.assertEqual(b['carried'], 1)
        with self.engine.connect() as c:
            st = c.execute(self.text("SELECT review_status, review_note, reviewed_by FROM ana_anomaly_alert "
                                     "WHERE run_id=:r"), {'r': b['run_id']}).one()
        self.assertEqual(tuple(st), ('NORMAL', '원천 확인', '검토자'))
        # 실패 실행은 실행 행만
        rid = store.save_error(self.engine, DROPOUT, '9.9.9', s, 'ValueError: 시험', t, t)
        with self.engine.connect() as c:
            row = c.execute(self.text("SELECT status, error_summary, metrics::text FROM ana_model_run "
                                      "WHERE run_id=:r"), {'r': rid}).one()
            n = c.execute(self.text("SELECT count(*) FROM ana_dropout_factor WHERE run_id=:r"), {'r': rid}).scalar()
        self.assertEqual(row[0], 'ERROR')
        self.assertIn('시험', row[1])
        self.assertEqual(n, 0)
        store.link_batch(self.engine, [a['run_id'], b['run_id']], 777)
        with self.engine.connect() as c:
            self.assertEqual(c.execute(self.text("SELECT count(*) FROM ana_model_run WHERE batch_run_id=777")).scalar(), 2)


if __name__ == '__main__':
    unittest.main()
