# -*- coding: utf-8 -*-
"""
携程国内火车票 2027 全年业务预测（出行日口径 · 票量专项版 · 支持含港铁/不含港铁双口径）—— Zeus 生产调度脚本 (PySpark 版)

严格口径界定：
  1. 合作方限定：partner_name_std = 'Ctrip.Train'（纯 C 端，剔除智行、去哪儿、铁友、商旅等）
  2. 港铁双口径维度：is_incl_mtr IN ('含港铁', '不含港铁')，其中港铁定义为出发站或到达站含「香港西九龙」(is_hk_order=1)，含港铁取 0+1 全量，不含港铁仅取 0
  3. 产线维度：纯买 / 买得到 / 纯抢 / 合计
  4. 预测指标：出票量 (pred_issued_cnt) / 退票量 (pred_refund_cnt) / 净票量 (pred_net_cnt) / 退票率 (pred_refund_rate)
  5. 时间锚点：车票实际发车日期 depart_merge_date（整合原票与改签后的最终出行日期）
  6. 防右删失机制：严格限定训练与定标样本 depart_merge_date <= yesterday (T-1)，剔除尚未发车的在途预售半成品数据
"""
import sys
from datetime import datetime, timedelta
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor
from pyspark.sql import SparkSession

TARGET_TABLE = "mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_daily_di"
SRC_SOL_TABLE = "dws_traindb.cdm_dws_trn_ord_solution_dtl_di"
SRC_ORD_TABLE = "dws_traindb.cdm_dws_trn_ord_order_dtl_di"
SRC_DIM_TABLE = "dim_traindb.dim_trn_date_label_df"

LINES = ['纯买', '买得到', '纯抢']
MTR_SCOPES = ['含港铁', '不含港铁']
WIN = 28
ALL_HOLS = ['元旦', '春节', '清明', '劳动', '端午', '中秋', '国庆']

MAKEUP_WORKDAYS_2025 = ['2025-01-26', '2025-02-08', '2025-04-27', '2025-09-28', '2025-10-11']
MAKEUP_WORKDAYS_2026 = ['2026-01-04', '2026-02-14', '2026-02-28', '2026-05-09', '2026-09-20', '2026-10-10']
MAKEUP_WORKDAYS_2027 = ['2027-01-31', '2027-02-14', '2027-05-08', '2027-09-26', '2027-10-09']
ALL_MAKEUP = set(MAKEUP_WORKDAYS_2025 + MAKEUP_WORKDAYS_2026 + MAKEUP_WORKDAYS_2027)

# 2027 单日假 (端午6.9、中秋9.15，由历史3天小长假缩为周三1天单休) 分产线出行脉冲保留系数
SINGLE_DAY_DEPART_PULSE_KEEP = {'纯买': 0.45, '买得到': 0.28, '纯抢': 0.20}

# 三档动态分位系数（基于正态分位：中性=P50期望[0.0*sigma]，保守=P25下行分位[-0.674*sigma]，悲观=P10压力分位[-1.282*sigma]）
TIER_Z_SCORES = {'中性': 0.0, '保守': -0.674, '悲观': -1.282}
TIME_DRIFT_MAP = {'纯买': +0.05, '买得到': -0.02, '纯抢': -0.10}


def get_hol_slot_key(row):
    """为每个节假日/春运日生成唯一的脉冲相位锚点 Key，用于提取数仓真实脉冲画像"""
    d2c = int(row['d2cny'])
    if -12 <= d2c <= 12:
        if row['dt'].year == 2027 and d2c == 8:
            return 'CNY_7'
        return f'CNY_{d2c}'
    grp = row['active_hol_grp']
    if grp != '无' and grp != '春节':
        gs = int(row['gap_to_hol_start'])
        ge = int(row['gap_to_hol_end'])
        hlen = int(row['active_hol_len'])
        if gs in (-2, -1, 0):
            return f'{grp}_START_{gs}'
        elif ge in (-1, 0, 1):
            return f'{grp}_END_{ge}'
        elif 0 < gs < hlen - 1:
            return f'{grp}_MID_{gs}'
    return 'NORM'


def build_depart_calendar_features(df_cal_raw):
    """基于中台稳定维表 dim_traindb.dim_trn_date_label_df 构建出行日五段式节假日脉冲与春运特征"""
    cal = df_cal_raw.sort_values('dt').copy().reset_index(drop=True)
    cal['date_str'] = cal['dt'].dt.strftime('%Y-%m-%d')
    cal['hol_name'] = cal['hol_name'].replace({'null': '', None: ''}).fillna('')
    cal['bk_name'] = cal['bk_name'].replace({'null': '', None: ''}).fillna('')
    cal['hol_idx_f'] = pd.to_numeric(cal['hol_idx'], errors='coerce').fillna(0)
    cal['bk_idx_f'] = pd.to_numeric(cal['bk_idx'], errors='coerce').fillna(0)
    cal['hol_grp'] = cal['hol_name'].str.replace('假期', '', regex=False).replace({'': '无', '国庆中秋': '国庆'})
    cal['bk_hol'] = cal['bk_name'].str.extract(r'^(.+?)开抢')[0].fillna('无').replace({'国庆中秋': '国庆'})

    cal['is_makeup_workday'] = cal['date_str'].isin(ALL_MAKEUP).astype(int)
    cal.loc[cal['is_makeup_workday'] == 1, 'is_wknd'] = 0

    cal['non_cny_hol_idx'] = np.where(cal['hol_grp'] == '春节', 0.0, cal['hol_idx_f'])

    is_h = (cal['hol_idx_f'] > 0) & (cal['hol_grp'] != '春节')
    cal['block_id'] = (is_h != is_h.shift(1)).cumsum()
    blocks = []
    for _, grp in cal[is_h].groupby('block_id'):
        blocks.append({
            'hol_grp': grp['hol_grp'].iloc[0],
            'start_dt': grp['dt'].min(),
            'end_dt': grp['dt'].max(),
            'hol_len': float(len(grp))
        })

    n = len(cal)
    gap_to_start = np.full(n, 99.0)
    gap_to_end = np.full(n, 99.0)
    active_hol_len = np.zeros(n)
    active_hol_grp = ['无'] * n
    hol_rel_pos = np.full(n, -1.0)

    for idx, d_val in enumerate(cal['dt']):
        best_b = None
        best_prio = 999
        for b in blocks:
            gs = (d_val - b['start_dt']).days
            ge = (d_val - b['end_dt']).days
            if -3 <= gs <= (b['hol_len'] - 1 + 2):
                if 0 <= gs < b['hol_len']:
                    prio = 0
                elif gs == -1:
                    prio = 1
                elif ge == 1:
                    prio = 2
                elif gs == -2:
                    prio = 3
                else:
                    prio = 4
                if prio < best_prio:
                    best_prio = prio
                    best_b = (b, gs, ge)
        if best_b is not None:
            b, gs, ge = best_b
            gap_to_start[idx] = float(gs)
            gap_to_end[idx] = float(ge)
            active_hol_len[idx] = b['hol_len']
            active_hol_grp[idx] = b['hol_grp']
            if 0 <= gs < b['hol_len']:
                hol_rel_pos[idx] = gs / max(b['hol_len'] - 1.0, 1.0)

    cal['gap_to_hol_start'] = gap_to_start
    cal['gap_to_hol_end'] = gap_to_end
    cal['active_hol_len'] = active_hol_len
    cal['active_hol_grp'] = active_hol_grp
    cal['hol_rel_pos'] = hol_rel_pos

    cal['is_pre_hol_2d'] = (cal['gap_to_hol_start'] == -2).astype(int)
    cal['is_pre_hol_1d'] = (cal['gap_to_hol_start'] == -1).astype(int)
    cal['is_hol_first_day'] = (cal['gap_to_hol_start'] == 0).astype(int)
    cal['is_hol_day2'] = (cal['non_cny_hol_idx'] == 2).astype(int)
    cal['is_hol_day3'] = (cal['non_cny_hol_idx'] == 3).astype(int)
    cal['is_hol_penult_day'] = ((cal['gap_to_hol_end'] == -1) & (cal['active_hol_len'] >= 3)).astype(int)
    cal['is_hol_last_day'] = (cal['gap_to_hol_end'] == 0).astype(int)
    cal['is_post_hol_1d'] = (cal['gap_to_hol_end'] == 1).astype(int)

    cal['cny_rel_day'] = np.where(cal['d2cny'].abs() <= 20, cal['d2cny'], 99)
    cal['is_cny_pre_peak'] = ((cal['d2cny'] >= -6) & (cal['d2cny'] <= -2)).astype(int)
    cal['is_cny_pre_1d'] = (cal['d2cny'] == -1).astype(int)
    cal['is_cny_eve'] = (cal['d2cny'] == 0).astype(int)
    cal['is_cny_day1'] = (cal['d2cny'] == 1).astype(int)
    cal['is_cny_day2_3'] = ((cal['d2cny'] >= 2) & (cal['d2cny'] <= 3)).astype(int)
    cal['is_cny_post_peak'] = ((cal['d2cny'] >= 5) & (cal['d2cny'] <= 8)).astype(int)
    cal['is_cny_last_2d'] = (((cal['hol_grp'] == '春节') & (cal['hol_idx_f'] >= 7)) | (cal['d2cny'].isin([6, 7]))).astype(int)
    cal['is_cny_post_tail'] = ((cal['d2cny'] >= 9) & (cal['d2cny'] <= 15)).astype(int)

    cal['month'] = cal['dt'].dt.month
    cal['doy'] = cal['dt'].dt.dayofyear
    cal['sin_doy'] = np.sin(2.0 * np.pi * cal['doy'] / 365.25)
    cal['cos_doy'] = np.cos(2.0 * np.pi * cal['doy'] / 365.25)
    cal['sin2_doy'] = np.sin(4.0 * np.pi * cal['doy'] / 365.25)
    cal['cos2_doy'] = np.cos(4.0 * np.pi * cal['doy'] / 365.25)
    cal['sin_dow'] = np.sin(2.0 * np.pi * cal['dow'] / 7.0)
    cal['cos_dow'] = np.cos(2.0 * np.pi * cal['dow'] / 7.0)
    cal['is_summer_rush'] = cal['month'].isin([7, 8]).astype(int)

    for h in ALL_HOLS:
        cal[f'is_act_hol_{h}'] = (cal['active_hol_grp'] == h).astype(int)
        cal[f'is_hol_{h}'] = (cal['hol_grp'] == h).astype(int)

    cal['slot_key'] = [get_hol_slot_key(r) for _, r in cal.iterrows()]
    return cal


def get_feature_lists():
    feats = [
        'dow', 'is_wknd', 'is_makeup_workday', 'month', 'is_summer_rush',
        'sin_doy', 'cos_doy', 'sin2_doy', 'cos2_doy', 'sin_dow', 'cos_dow',
        'd2cny', 'cny_rel_day', 'non_cny_hol_idx', 'active_hol_len', 'gap_to_hol_start', 'gap_to_hol_end', 'hol_rel_pos',
        'is_pre_hol_2d', 'is_pre_hol_1d', 'is_hol_first_day', 'is_hol_day2', 'is_hol_day3',
        'is_hol_penult_day', 'is_hol_last_day', 'is_post_hol_1d',
        'is_cny_pre_peak', 'is_cny_pre_1d', 'is_cny_eve', 'is_cny_day1', 'is_cny_day2_3', 'is_cny_post_peak', 'is_cny_last_2d', 'is_cny_post_tail'
    ] + [f'is_act_hol_{h}' for h in ALL_HOLS] + [f'is_hol_{h}' for h in ALL_HOLS]
    rf_feats = feats + ['pred_ratio_feat', 'pred_iss_ratio_feat']
    return feats, rf_feats


def run_depart_scope_pipeline(df_hist_scope, cal_feat, forecast_date, mtr_scope):
    """针对单个港铁口径 ('含港铁' 或 '不含港铁') 端到端执行出行日模型训练、五段式脉冲锚定与三档预测"""
    df_m = df_hist_scope[['date', 'line', 'issued', 'refund', 'net']].copy()
    df_m['refund_rate'] = df_m['refund'] / np.maximum(df_m['issued'], 1.0)
    df_m = df_m.merge(cal_feat, on='date', how='left').sort_values(['dt', 'line']).reset_index(drop=True)

    feats, rf_feats = get_feature_lists()

    lines_res = []
    for line in LINES:
        sub = df_m[df_m['line'] == line].sort_values('dt').copy()
        sub['year'] = sub['dt'].dt.year
        is_norm = (sub['active_hol_len'] == 0) & (sub['d2cny'].abs() > 20) & (sub['is_makeup_workday'] == 0)
        sub['is_norm'] = is_norm.astype(int)

        ref_mask = is_norm & (sub['doy'] >= 91) & (sub['doy'] <= 304) & (~sub['month'].isin([7, 8]))
        yr_net_base = sub[ref_mask].groupby('year')['net'].median().to_dict()
        yr_iss_base = sub[ref_mask].groupby('year')['issued'].median().to_dict()

        sub['base'] = sub['year'].map(yr_net_base)
        sub['ratio'] = np.clip(sub['net'] / np.maximum(sub['base'], 1.0), 0.20, 55.0)

        sub['iss_base'] = sub['year'].map(yr_iss_base)
        sub['iss_ratio'] = np.clip(sub['issued'] / np.maximum(sub['iss_base'], 1.0), 0.20, 60.0)
        lines_res.append(sub)

    train_df = pd.concat(lines_res, ignore_index=True).sort_values(['dt', 'line']).reset_index(drop=True)
    train_df['is_peak'] = ((train_df['active_hol_len'] > 0) | (train_df['d2cny'].abs() <= 20)).astype(int)

    max_dt = train_df['dt'].max()
    max_doy_26 = int(train_df[train_df['year'] == 2026]['doy'].max())
    sub_comp = train_df[(train_df['doy'] >= 91) & (train_df['doy'] <= max_doy_26)]

    ratio_models, iss_models, refund_models = {}, {}, {}
    emp_net_anchors, emp_iss_anchors = {}, {}
    recent_levels, recent_iss_levels, recent_rf_scales = {}, {}, {}
    bases_2026, iss_bases_2026, dyn_params = {}, {}, {}

    for line in LINES:
        sub = train_df[train_df['line'] == line].sort_values('dt').copy()
        base_w = 0.5 ** ((max_dt - sub['dt']).dt.days.values / 180.0)
        peak_boost = np.where(sub['slot_key'] != 'NORM', 3.0, 1.0)
        sample_w = base_w * peak_boost

        m_r = GradientBoostingRegressor(n_estimators=260, learning_rate=0.05, max_depth=4, random_state=42)
        m_r.fit(sub[feats], sub['ratio'], sample_weight=sample_w)
        ratio_models[line] = m_r

        m_iss = GradientBoostingRegressor(n_estimators=260, learning_rate=0.05, max_depth=4, random_state=42)
        m_iss.fit(sub[feats], sub['iss_ratio'], sample_weight=sample_w)
        iss_models[line] = m_iss

        sub['w_emp'] = base_w
        emp_r_map, emp_i_map = {}, {}
        for sk, grp in sub[sub['slot_key'] != 'NORM'].groupby('slot_key'):
            emp_r_map[sk] = float(np.sum(grp['ratio'] * grp['w_emp']) / np.sum(grp['w_emp']))
            emp_i_map[sk] = float(np.sum(grp['iss_ratio'] * grp['w_emp']) / np.sum(grp['w_emp']))
        emp_net_anchors[line] = emp_r_map
        emp_iss_anchors[line] = emp_i_map

        sub['pred_ratio_feat'] = m_r.predict(sub[feats])
        sub['pred_iss_ratio_feat'] = m_iss.predict(sub[feats])

        sub_rf = sub.dropna(subset=['refund_rate']).copy()
        w_rf = (0.5 ** ((max_dt - sub_rf['dt']).dt.days.values / 180.0)) * np.where(sub_rf['slot_key'] != 'NORM', 2.5, 1.0)
        m_rf = GradientBoostingRegressor(n_estimators=220, learning_rate=0.05, max_depth=4, random_state=42)
        m_rf.fit(sub_rf[rf_feats], sub_rf['refund_rate'], sample_weight=w_rf)
        refund_models[line] = m_rf

        l_comp = sub_comp[sub_comp['line'] == line]
        p25 = float(l_comp[(l_comp['year'] == 2025) & (l_comp['is_peak'] == 1)]['net'].mean())
        p26 = float(l_comp[(l_comp['year'] == 2026) & (l_comp['is_peak'] == 1)]['net'].mean())
        yoy_peak = (p26 - p25) / max(p25, 1.0)

        n25 = float(l_comp[(l_comp['year'] == 2025) & (l_comp['is_peak'] == 0)]['net'].mean())
        n26 = float(l_comp[(l_comp['year'] == 2026) & (l_comp['is_peak'] == 0)]['net'].mean())
        yoy_norm = (n26 - n25) / max(n25, 1.0)

        w_piv = l_comp.groupby(['year', 'month', 'is_peak'])['net'].mean().unstack('year').dropna()
        w_yoy = (w_piv[2026] - w_piv[2025]) / np.maximum(w_piv[2025], 1.0)
        sigma_norm_raw = float(w_yoy.xs(0, level='is_peak').std()) if 0 in w_yoy.index.get_level_values('is_peak') else 0.045
        sigma_peak_raw = float(w_yoy.xs(1, level='is_peak').std()) if 1 in w_yoy.index.get_level_values('is_peak') else 0.035

        dyn_params[line] = {
            'yoy_peak': float(np.clip(yoy_peak * 0.85, -0.35, -0.04)),
            'yoy_norm': float(np.clip(yoy_norm * 0.85, -0.45, -0.05)),
            'sigma_norm': float(np.clip(sigma_norm_raw, 0.035, 0.085)),
            'sigma_peak': float(np.clip(sigma_peak_raw * 0.80, 0.025, 0.065)),
            'time_drift': TIME_DRIFT_MAP[line],
        }

        win_df = sub.iloc[-WIN:].copy()
        norm_df = win_df[win_df['is_norm'] == 1]
        cal_df = norm_df if len(norm_df) >= 7 else win_df
        w_cal = 0.5 ** ((cal_df['dt'].max() - cal_df['dt']).dt.days.values / 12.0)

        level_recent = float(np.sum(cal_df['net'].values * w_cal) / max(np.sum(m_r.predict(cal_df[feats]) * w_cal), 1.0))
        level_iss_recent = float(np.sum(cal_df['issued'].values * w_cal) / max(np.sum(m_iss.predict(cal_df[feats]) * w_cal), 1.0))
        act_rf_norm = float(np.sum(cal_df['refund'].values * w_cal) / max(np.sum(cal_df['issued'].values * w_cal), 1.0))
        pred_rf_norm = float(np.sum(m_rf.predict(cal_df[rf_feats]) * cal_df['issued'].values * w_cal) / max(np.sum(cal_df['issued'].values * w_cal), 1.0))
        rf_scale = float(np.clip(act_rf_norm / max(pred_rf_norm, 0.01), 0.85, 1.15))

        recent_levels[line] = level_recent
        recent_iss_levels[line] = level_iss_recent
        recent_rf_scales[line] = rf_scale

        post_shock_norm = sub[(sub['dt'] >= '2026-04-01') & (sub['dt'] <= '2026-10-31') & (sub['is_norm'] == 1)]
        bases_2026[line] = float(post_shock_norm['net'].sum() / max(m_r.predict(post_shock_norm[feats]).sum(), 1.0))
        iss_bases_2026[line] = float(post_shock_norm['issued'].sum() / max(m_iss.predict(post_shock_norm[feats]).sum(), 1.0))
        print(f"口径 [{mtr_scope}] 产线 [{line}] 出行日定标完成: 净票水位={level_recent:.1f}, 出票水位={level_iss_recent:.1f}, 退票率校准={rf_scale:.3f}")

    df_fut = cal_feat[(cal_feat['date_str'] >= '2026-10-15') & (cal_feat['date_str'] <= '2027-12-31')].copy().reset_index(drop=True)
    hol_27_max = df_fut[(df_fut['dt'].dt.year == 2027) & (df_fut['hol_grp'] != '无')].groupby('hol_grp')['hol_idx_f'].max()
    single_day_hols_2027 = list(hol_27_max[hol_27_max == 1].index)

    hist_end_dt = max_dt

    all_preds = []
    for tier in ['中性', '保守', '悲观']:
        z_tier = TIER_Z_SCORES[tier]
        tier_dfs = []
        for line in LINES:
            df = df_fut.copy()
            pred_ratio = ratio_models[line].predict(df[feats]).copy()
            pred_iss_ratio = iss_models[line].predict(df[feats]).copy()

            emp_r_map = emp_net_anchors[line]
            emp_i_map = emp_iss_anchors[line]
            for idx_r, sk in enumerate(df['slot_key'].values):
                if sk != 'NORM' and sk in emp_r_map:
                    pred_ratio[idx_r] = 0.40 * pred_ratio[idx_r] + 0.60 * emp_r_map[sk]
                    pred_iss_ratio[idx_r] = 0.40 * pred_iss_ratio[idx_r] + 0.60 * emp_i_map[sk]

            m_1d_hol = (df['dt'].dt.year == 2027) & (df['active_hol_grp'].isin(single_day_hols_2027))
            keep_k = SINGLE_DAY_DEPART_PULSE_KEEP[line]
            m_r_pos = m_1d_hol & (pred_ratio > 1.0)
            pred_ratio[m_r_pos] = 1.0 + keep_k * (pred_ratio[m_r_pos] - 1.0)
            m_i_pos = m_1d_hol & (pred_iss_ratio > 1.0)
            pred_iss_ratio[m_i_pos] = 1.0 + keep_k * (pred_iss_ratio[m_i_pos] - 1.0)

            df['pred_ratio_feat'] = pred_ratio
            df['pred_iss_ratio_feat'] = pred_iss_ratio
            raw_pred_rf = refund_models[line].predict(df[rf_feats])

            r_span = max(pred_ratio.max() - pred_ratio.min(), 1e-4)
            rf_span = max(raw_pred_rf.max() - raw_pred_rf.min(), 1e-4)
            tau = np.clip(0.5 * (pred_ratio - pred_ratio.min()) / r_span + 0.5 * (raw_pred_rf - raw_pred_rf.min()) / rf_span, 0.0, 1.0)

            n = len(df)
            prog = np.linspace(0.0, 1.0, n)
            horizon_fan = 0.45 + 0.55 * np.sqrt(prog)
            sigma_t = (1.0 - tau) * dyn_params[line]['sigma_norm'] + tau * dyn_params[line]['sigma_peak']
            dynamic_tier_offset_t = z_tier * sigma_t * horizon_fan

            r_norm_t = dyn_params[line]['yoy_norm'] + prog * dyn_params[line]['time_drift'] + dynamic_tier_offset_t
            r_peak_t = dyn_params[line]['yoy_peak'] + 0.5 * prog * dyn_params[line]['time_drift'] + dynamic_tier_offset_t
            dynamic_tier_rates = (1.0 - tau) * r_norm_t + tau * r_peak_t

            levels, iss_levels, rf_scales, level_types = np.zeros(n), np.zeros(n), np.zeros(n), []
            dts_fut = df['dt'].values
            for i in range(n):
                level_tier_i = bases_2026[line] * (1.0 + dynamic_tier_rates[i])
                iss_level_tier_i = iss_bases_2026[line] * (1.0 + dynamic_tier_rates[i])
                recent_tier_mult = 1.0 + dynamic_tier_offset_t[i] * 0.5 if pd.to_datetime(dts_fut[i]) > hist_end_dt else 1.0
                lvl_rec_i = recent_levels[line] * recent_tier_mult
                iss_rec_i = recent_iss_levels[line] * recent_tier_mult

                if i <= 60:
                    levels[i] = lvl_rec_i
                    iss_levels[i] = iss_rec_i
                    level_types.append('rolling_28d')
                elif i <= 180:
                    alpha = (i - 60) / 120.0
                    levels[i] = (1.0 - alpha) * lvl_rec_i + alpha * level_tier_i
                    iss_levels[i] = (1.0 - alpha) * iss_rec_i + alpha * iss_level_tier_i
                    level_types.append('transition')
                else:
                    levels[i] = level_tier_i
                    iss_levels[i] = iss_level_tier_i
                    level_types.append('tier_target')

                if i <= 30:
                    rf_scales[i] = recent_rf_scales[line]
                elif i <= 90:
                    rf_scales[i] = (1.0 - (i - 30) / 60.0) * recent_rf_scales[line] + ((i - 30) / 60.0) * 1.0
                else:
                    rf_scales[i] = 1.0

            pred_net = levels * pred_ratio
            pred_rf_cal = np.clip(raw_pred_rf * rf_scales, 0.05, 0.50)
            pred_iss_inv = pred_net / (1.0 - pred_rf_cal)
            pred_iss_dir = iss_levels * pred_iss_ratio
            pred_issued = np.maximum(0.5 * pred_iss_dir + 0.5 * pred_iss_inv, pred_net * 1.05)
            pred_refund = pred_issued - pred_net
            pred_rf = np.clip(pred_refund / np.maximum(pred_issued, 1.0), 0.05, 0.50)

            df['tier'] = tier
            df['line'] = line
            df['is_incl_mtr'] = mtr_scope
            df['pred_net_cnt'] = pred_net
            df['pred_issued_cnt'] = pred_issued
            df['pred_refund_cnt'] = pred_refund
            df['pred_refund_rate'] = pred_rf
            df['level_type'] = level_types
            tier_dfs.append(df)

        cat_df = pd.concat(tier_dfs, ignore_index=True)
        sum_cols = ['pred_net_cnt', 'pred_issued_cnt', 'pred_refund_cnt']
        agg_tot = cat_df.groupby('dt')[sum_cols].sum().reset_index()
        agg_tot['tier'] = tier
        agg_tot['line'] = '合计'
        agg_tot['is_incl_mtr'] = mtr_scope
        agg_tot['date'] = agg_tot['dt'].dt.strftime('%Y-%m-%d')
        agg_tot['pred_refund_rate'] = agg_tot['pred_refund_cnt'] / agg_tot['pred_issued_cnt']
        lt_map = dict(zip(tier_dfs[0]['date'], tier_dfs[0]['level_type']))
        agg_tot['level_type'] = agg_tot['date'].map(lt_map)
        all_preds.append(pd.concat([cat_df, agg_tot], ignore_index=True))

    final_df = pd.concat(all_preds, ignore_index=True)
    final_df['forecast_date'] = forecast_date
    final_df['target_date'] = final_df['date']
    res_cols = ['forecast_date', 'target_date', 'tier', 'line',
                'pred_net_cnt', 'pred_issued_cnt', 'pred_refund_cnt',
                'pred_refund_rate', 'level_type', 'is_incl_mtr']
    return final_df[res_cols].copy()


def main():
    spark = SparkSession.builder \
        .appName("trn_forecast_2027_depart_daily") \
        .enableHiveSupport() \
        .getOrCreate()

    if len(sys.argv) > 1 and sys.argv[1]:
        forecast_date = sys.argv[1]
    else:
        forecast_date = datetime.now().strftime('%Y-%m-%d')

    yesterday = (datetime.strptime(forecast_date, '%Y-%m-%d') - timedelta(days=1)).strftime('%Y-%m-%d')
    print(f"=== 火车票 2027 出行日口径预测启动: forecast_date={forecast_date}, 已完结出行日截至={yesterday} ===")

    dim_max_part = spark.sql(f"SELECT MAX(d) AS md FROM {SRC_DIM_TABLE}").collect()[0]['md']

    sql_hist = f"""
    SELECT
      s.depart_date AS date,
      s.solution_business_type_cn AS line,
      CAST(sum(s.solution_agent_ticket_cnt) AS double) AS issued_all,
      CAST(sum(s.solution_refund_ticket_cnt) AS double) AS refund_all,
      CAST(sum(s.solution_agent_ticket_cnt - s.solution_refund_ticket_cnt) AS double) AS net_all,
      CAST(sum(if(s.is_hk_order = 0, s.solution_agent_ticket_cnt, 0)) AS double) AS issued_no_hk,
      CAST(sum(if(s.is_hk_order = 0, s.solution_refund_ticket_cnt, 0)) AS double) AS refund_no_hk,
      CAST(sum(if(s.is_hk_order = 0, s.solution_agent_ticket_cnt - s.solution_refund_ticket_cnt, 0)) AS double) AS net_no_hk
    FROM (
      SELECT
        d,
        solution_code,
        max(solution_business_type_cn) AS solution_business_type_cn,
        max(substr(solution_dpt_time, 1, 10)) AS depart_date,
        max(solution_agent_ticket_cnt) AS solution_agent_ticket_cnt,
        max(solution_refund_ticket_cnt) AS solution_refund_ticket_cnt,
        max(CASE WHEN solution_depart_station_name LIKE '%香港西九龙%' OR solution_arrival_station_name LIKE '%香港西九龙%' THEN 1 ELSE 0 END) AS is_hk_order
      FROM {SRC_SOL_TABLE}
      WHERE d BETWEEN '2024-12-15' AND '{yesterday}'
        AND partner_name_std = 'Ctrip.Train'
        AND solution_business_type_cn IN ('纯买', '买得到', '纯抢')
        AND solution_agent_ticket_cnt > 0
        AND substr(solution_dpt_time, 1, 10) BETWEEN '2025-01-01' AND '{yesterday}'
      GROUP BY d, solution_code
    ) s
    LEFT JOIN (
      SELECT DISTINCT d, cast(order_id AS string) AS solution_code
      FROM {SRC_ORD_TABLE}
      WHERE d BETWEEN '2024-12-15' AND '{yesterday}'
        AND partner_name_std = 'Ctrip.Train'
        AND sync_order_type_cn = '常规同步'
    ) sync_ord
      ON s.d = sync_ord.d
      AND s.solution_code = sync_ord.solution_code
    WHERE sync_ord.solution_code IS NULL
    GROUP BY s.depart_date, s.solution_business_type_cn
    """
    df_h_raw = spark.sql(sql_hist).toPandas()

    sql_cal = f"""
    SELECT
      date_solar AS date,
      day_of_week AS dow,
      is_weekend AS is_wknd,
      holiday_name AS hol_name,
      holiday_day_name AS hol_day_name,
      holiday_day_index AS hol_idx,
      booking_day_name AS bk_name,
      booking_day_index AS bk_idx,
      days_to_cny_eve AS d2cny
    FROM {SRC_DIM_TABLE}
    WHERE d = '{dim_max_part}'
      AND date_solar BETWEEN '2025-01-01' AND '2027-12-31'
    ORDER BY date_solar
    """
    df_cal = spark.sql(sql_cal).toPandas()
    df_cal['dt'] = pd.to_datetime(df_cal['date'])
    cal_feat = build_depart_calendar_features(df_cal)

    all_scope_dfs = []
    for mtr_scope in MTR_SCOPES:
        df_h = df_h_raw.copy()
        if mtr_scope == '含港铁':
            df_h['issued'] = df_h['issued_all']
            df_h['refund'] = df_h['refund_all']
            df_h['net'] = df_h['net_all']
        else:
            df_h['issued'] = df_h['issued_no_hk']
            df_h['refund'] = df_h['refund_no_hk']
            df_h['net'] = df_h['net_no_hk']
        scope_df = run_depart_scope_pipeline(df_h, cal_feat, forecast_date, mtr_scope)
        all_scope_dfs.append(scope_df)

    out_df = pd.concat(all_scope_dfs, ignore_index=True)

    spark_out = spark.createDataFrame(out_df)
    spark_out.createOrReplaceTempView("tmp_depart_forecast_view")
    spark.sql(f"""
    INSERT OVERWRITE TABLE {TARGET_TABLE} PARTITION (d='{forecast_date}')
    SELECT
      forecast_date, target_date, tier, line,
      pred_net_cnt, pred_issued_cnt, pred_refund_cnt,
      pred_refund_rate, level_type, is_incl_mtr
    FROM tmp_depart_forecast_view
    """)
    print(f"=== 成功写入中台出行日预测目标表 {TARGET_TABLE} 分区 d='{forecast_date}'，行数: {len(out_df)} ===")
    spark.stop()


if __name__ == '__main__':
    main()
