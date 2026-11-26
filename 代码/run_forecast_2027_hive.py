# -*- coding: utf-8 -*-
"""
火车票 2027 业务预测主执行脚本 (出票日口径 · 本地执行与落表版 · 支持含港铁/不含港铁双口径)

用法：
  python3 run_forecast_2027_hive.py [--date 2026-11-25] [--no-hive]
"""
import argparse
import json
import os
import subprocess
import sys
import types
import pandas as pd

if 'pyspark' not in sys.modules:
    sys.modules['pyspark'] = types.ModuleType('pyspark')
    sys.modules['pyspark.sql'] = types.ModuleType('pyspark.sql')
    sys.modules['pyspark.sql'].SparkSession = object

from zeus_forecast_2027 import (
    MTR_SCOPES,
    TARGET_TABLE,
    SRC_DIM_TABLE,
    normalize_dim_calendar,
    featurize,
    run_scope_pipeline,
)

SCRIPTS = '/Users/xinyhu/.agents/skills/adhoc-artnova-data-access/scripts'


def run_adhoc_sql(sql, label="SQL", exec_mode="STARROCKS_HIVE", timeout=600):
    r = subprocess.run(
        ['python3', 'adhoc_sql.py', '--browser', 'chrome', '--exec-mode', exec_mode,
         '--insecure', '--limit-disable', '--format', 'json', '--sql', sql],
        cwd=SCRIPTS, capture_output=True, text=True, timeout=timeout
    )
    txt = r.stdout
    k = txt.find('{')
    if k < 0:
        raise RuntimeError(f"[{label}] 执行失败:\nstdout={txt[:500]}\nstderr={r.stderr[:500]}")
    d = json.loads(txt[k:txt.rindex('}') + 1])
    if d.get('status') != 'FINISHED':
        raise RuntimeError(f"[{label}] 异常未完成: {str(d)[:500]}")
    return d


def load_history_and_dim(forecast_date):
    yesterday = (pd.to_datetime(forecast_date) - pd.Timedelta(days=1)).strftime('%Y-%m-%d')
    res_part = run_adhoc_sql(f"SELECT d FROM {SRC_DIM_TABLE} GROUP BY d ORDER BY d DESC LIMIT 1", "获取时间维表最新分区")
    dim_part = res_part['rows'][0][0]
    print(f"1. 从数仓加载含港铁/不含港铁双口径业务数据（2025-01-01 至 {yesterday}）与维表 {SRC_DIM_TABLE} (d='{dim_part}')...")

    sql_hist = f"""
    SELECT
      b.business_date AS date,
      b.solution_business_type_cn AS line,
      sum(b.agent_ticket_cnt) AS issued_all,
      sum(b.refund_ticket_cnt) AS refund_all,
      sum(b.net_agent_ticket_cnt) AS net_all,
      sum(b.profit_amt) AS profit_all,
      sum(if(coalesce(b.is_hk_order, 0) = 0, b.agent_ticket_cnt, 0)) AS issued_no_hk,
      sum(if(coalesce(b.is_hk_order, 0) = 0, b.refund_ticket_cnt, 0)) AS refund_no_hk,
      sum(if(coalesce(b.is_hk_order, 0) = 0, b.net_agent_ticket_cnt, 0)) AS net_no_hk,
      sum(if(coalesce(b.is_hk_order, 0) = 0, b.profit_amt, 0)) AS profit_no_hk,
      d.day_of_week AS dow,
      d.is_weekend AS is_wknd,
      d.holiday_name AS hol_name,
      d.holiday_day_name AS hol_day_name,
      d.holiday_day_index AS hol_idx,
      d.booking_day_name AS bk_name,
      d.booking_day_index AS bk_idx,
      d.days_to_cny_eve AS d2cny
    FROM dms_traindb.cdm_dms_trn_ord_core_idx_sum_di b
    INNER JOIN {SRC_DIM_TABLE} d
      ON b.business_date = d.date_solar
    WHERE b.d BETWEEN '2025-01-01' AND '{yesterday}'
      AND d.d = '{dim_part}'
      AND b.partner_name = 'Ctrip.Train'
      AND b.solution_business_type_cn IN ('纯买', '买得到', '纯抢')
    GROUP BY
      b.business_date,
      b.solution_business_type_cn,
      d.day_of_week,
      d.is_weekend,
      d.holiday_name,
      d.holiday_day_name,
      d.holiday_day_index,
      d.booking_day_name,
      d.booking_day_index,
      d.days_to_cny_eve
    ORDER BY b.business_date, b.solution_business_type_cn
    """
    res_hist = run_adhoc_sql(sql_hist, "拉取双口径历史数据")
    cols_h = [
        'date', 'line',
        'issued_all', 'refund_all', 'net_all', 'profit_all',
        'issued_no_hk', 'refund_no_hk', 'net_no_hk', 'profit_no_hk',
        'dow', 'is_wknd', 'hol_name', 'hol_day_name', 'hol_idx', 'bk_name', 'bk_idx', 'd2cny'
    ]
    df_h = pd.DataFrame(res_hist['rows'], columns=cols_h).replace({'null': None, '': None})
    for c in ['issued_all', 'refund_all', 'net_all', 'profit_all', 'issued_no_hk', 'refund_no_hk', 'net_no_hk', 'profit_no_hk']:
        df_h[c] = df_h[c].astype(float)
    for c in ['dow', 'is_wknd', 'hol_idx', 'bk_idx', 'd2cny']:
        df_h[c] = pd.to_numeric(df_h[c], errors='coerce')
    df_h['dt'] = pd.to_datetime(df_h['date'])

    sql_fut = f"""
    SELECT
      date_solar, day_of_week, is_weekend, holiday_name, holiday_day_name,
      holiday_day_index, booking_day_name, booking_day_index, days_to_cny_eve
    FROM {SRC_DIM_TABLE}
    WHERE d = '{dim_part}'
      AND date_solar BETWEEN '2026-10-15' AND '2027-12-31'
    ORDER BY date_solar
    """
    res_fut = run_adhoc_sql(sql_fut, "拉取未来维度数据")
    cols_f = ['date', 'dow', 'is_wknd', 'hol_name', 'hol_day_name', 'hol_idx', 'bk_name', 'bk_idx', 'd2cny']
    df_f = pd.DataFrame(res_fut['rows'], columns=cols_f).replace({'null': None, '': None})
    for c in ['dow', 'is_wknd', 'hol_idx', 'bk_idx', 'd2cny']:
        df_f[c] = pd.to_numeric(df_f[c], errors='coerce')
    df_f['dt'] = pd.to_datetime(df_f['date'])

    df_h = normalize_dim_calendar(df_h)
    df_f = normalize_dim_calendar(df_f)
    return df_h, df_f


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--date', default='2026-11-25', help='预测基准日期 (YYYY-MM-DD)')
    parser.add_argument('--out-csv', default='', help='输出本地 CSV 路径')
    args = parser.parse_args()
    forecast_date = args.date

    df_h_raw, df_f = load_history_and_dim(forecast_date)
    df_fut = featurize(df_f)

    all_scope_dfs = []
    for mtr_scope in MTR_SCOPES:
        df_h = df_h_raw.copy()
        if mtr_scope == '含港铁':
            df_h['issued'] = df_h['issued_all']
            df_h['refund'] = df_h['refund_all']
            df_h['net'] = df_h['net_all']
            df_h['profit'] = df_h['profit_all']
        else:
            df_h['issued'] = df_h['issued_no_hk']
            df_h['refund'] = df_h['refund_no_hk']
            df_h['net'] = df_h['net_no_hk']
            df_h['profit'] = df_h['profit_no_hk']
        df_h['refund_rate'] = df_h['refund'] / df_h['issued'].clip(lower=1.0)
        scope_df = run_scope_pipeline(df_h, df_fut, mtr_scope)
        all_scope_dfs.append(scope_df)

    final_df = pd.concat(all_scope_dfs, ignore_index=True)
    final_df['forecast_date'] = forecast_date
    final_df['target_date'] = final_df['date']
    res_cols = [
        'forecast_date', 'target_date', 'tier', 'line',
        'pred_net_cnt', 'pred_issued_cnt', 'pred_refund_cnt',
        'pred_refund_rate', 'pred_unit_profit', 'pred_profit',
        'level_type', 'is_incl_mtr'
    ]
    out_df = final_df[res_cols].copy()

    if args.out_csv:
        out_df.to_csv(args.out_csv, index=False)
        print(f"✓ 预测结果已保存至: {args.out_csv} (共 {len(out_df)} 行)")


if __name__ == '__main__':
    main()
