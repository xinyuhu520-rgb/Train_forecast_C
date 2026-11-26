# -*- coding: utf-8 -*-
"""
携程国内火车票 2027 全年业务预测（出行日口径 · 本地离线运行主脚本 · 支持含港铁/不含港铁双口径）

用法：
  python3 run_forecast_2027_depart.py [--date 2026-11-25]
"""
import argparse
import os
import sys
import types
import pandas as pd

if 'pyspark' not in sys.modules:
    sys.modules['pyspark'] = types.ModuleType('pyspark')
    sys.modules['pyspark.sql'] = types.ModuleType('pyspark.sql')
    sys.modules['pyspark.sql'].SparkSession = object

from zeus_forecast_2027_depart import (
    MTR_SCOPES,
    build_depart_calendar_features,
    run_depart_scope_pipeline,
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, '数据')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--date', default='2026-11-25', help='预测执行日期 (YYYY-MM-DD)')
    args = parser.parse_args()

    df_hist = pd.read_pickle(os.path.join(DATA_DIR, 'depart_hist_2025_20261116.pkl'))
    df_cal = pd.read_pickle(os.path.join(DATA_DIR, 'dim_calendar_2025_2027.pkl'))
    cal_feat = build_depart_calendar_features(df_cal)

    all_scope_dfs = []
    for mtr_scope in MTR_SCOPES:
        df_h = df_hist.copy()
        if mtr_scope == '不含港铁' and 'issued_no_hk' in df_h.columns:
            df_h['issued'] = df_h['issued_no_hk']
            df_h['refund'] = df_h['refund_no_hk']
            df_h['net'] = df_h['net_no_hk']
        scope_df = run_depart_scope_pipeline(df_h, cal_feat, args.date, mtr_scope)
        all_scope_dfs.append(scope_df)

    out_df = pd.concat(all_scope_dfs, ignore_index=True)
    out_path = os.path.join(DATA_DIR, 'forecast_2027_depart_daily.csv')
    out_df.to_csv(out_path, index=False)
    print(f"✓ 出行日预测结果已保存至: {out_path} (共 {len(out_df)} 行)")


if __name__ == '__main__':
    main()
