-- ================================================================
-- 名称：2027 年预测专项-出行日 实际和预测一体化 (adm-trn-ord-forecast-2027-depart-combined-daily)
-- 功能描述：将截至 T-1 已完结出行日的实际业务票量与 2027 三档动态预测票量按「含港铁 / 不含港铁」双口径做全外连接融合落表。
-- 已采用 LATERAL VIEW explode 对齐中性、保守、悲观三档历史基准，确保任意档位或港铁口径筛选下 2025-2027 曲线完整连续。
-- 输入表：
--   mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_daily_di (上游 Python 出行日预测结果表，Job: 1640532)
--   dws_traindb.cdm_dws_trn_ord_solution_dtl_di (方案明细表，严格 Ctrip.Train 纯盘去重口径，Job: 1352399)
--   dws_traindb.cdm_dws_trn_ord_order_dtl_di (订单明细表，剔除 12306 常规同步单，Job: 1352241)
-- 输出表：
--   mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_combined_di (出行日实绩与预测一体化表，新增 is_incl_mtr 维度)
-- 创建人：hxy胡馨予
-- 创建时间：2026-11-17 (2026-11-25 升级新增 is_incl_mtr 含港铁/不含港铁双口径维度)
-- 运行类型：Hive SQL / Spark SQL (spark3)
-- 执行账号：trn_mplat_bi
-- 调度依赖：挂载依赖上游任务 1352399,1352241,1640532，完成后自动唤醒
-- ================================================================

INSERT OVERWRITE TABLE mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_combined_di PARTITION (d = '${zdt.format("yyyy-MM-dd")}')
SELECT
  '${zdt.format("yyyy-MM-dd")}' AS forecast_date,
  coalesce(p.target_date, a.target_date) AS target_date,
  substr(coalesce(p.target_date, a.target_date), 1, 4) AS target_year,
  substr(coalesce(p.target_date, a.target_date), 1, 7) AS target_month,
  coalesce(p.tier, a.tier) AS tier,
  coalesce(p.line, a.line) AS line,
  CASE
    WHEN a.act_issued_cnt IS NOT NULL AND p.pred_issued_cnt IS NOT NULL THEN '实际与预测重叠期'
    WHEN a.act_issued_cnt IS NOT NULL THEN '历史实际期'
    ELSE '未来预测期'
  END AS period_type,

  -- 统一拼接度量 (万张)
  round(coalesce(a.act_issued_cnt, p.pred_issued_cnt) / 1e4, 2) AS combined_issued_w,
  round(coalesce(a.act_net_cnt, p.pred_net_cnt) / 1e4, 2) AS combined_net_w,
  round(coalesce(a.act_refund_cnt, p.pred_refund_cnt) / 1e4, 2) AS combined_refund_w,

  -- 独立实际值度量 (仅已发车完结的出行日 <= T-1 有值，未来为 NULL)
  round(a.act_issued_cnt / 1e4, 2) AS act_issued_w,
  round(a.act_net_cnt / 1e4, 2) AS act_net_w,
  round(a.act_refund_cnt / 1e4, 2) AS act_refund_w,
  round(a.act_refund_cnt / a.act_issued_cnt * 100, 2) AS act_refund_rate_pct,

  -- 独立预测值度量 (万张)
  round(p.pred_issued_cnt / 1e4, 2) AS pred_issued_w,
  round(p.pred_net_cnt / 1e4, 2) AS pred_net_w,
  round(p.pred_refund_cnt / 1e4, 2) AS pred_refund_w,
  round(p.pred_refund_cnt / p.pred_issued_cnt * 100, 2) AS pred_refund_rate_pct,

  -- 偏差率追踪 (仅重叠期有值)
  round((p.pred_issued_cnt - a.act_issued_cnt) / a.act_issued_cnt * 100, 2) AS issued_diff_pct,
  round((p.pred_net_cnt - a.act_net_cnt) / a.act_net_cnt * 100, 2) AS net_diff_pct,

  -- 新增维度：是否包含港铁 ('含港铁' / '不含港铁')
  coalesce(p.is_incl_mtr, a.is_incl_mtr) AS is_incl_mtr
FROM (
  -- 1. 预测数据：读取上游任务 1640532 产出的最新出行日预测大盘
  SELECT
    target_date,
    line,
    '预测' AS data_source,
    tier,
    coalesce(is_incl_mtr, '含港铁') AS is_incl_mtr,
    pred_issued_cnt,
    pred_net_cnt,
    pred_refund_cnt
  FROM mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_daily_di
  WHERE d = (
    SELECT max(d)
    FROM mplat_bi_traindb.adm_trn_ord_forecast_2027_depart_daily_di
    WHERE d <= '${zdt.format("yyyy-MM-dd")}'
  )
) p
FULL OUTER JOIN (
  -- 2. 真实业务数据：同时产出 '含港铁'(0+1) 与 '不含港铁'(仅0) 并对齐三档
  SELECT
    act_raw.depart_date AS target_date,
    act_raw.line,
    '实际' AS data_source,
    t.tier,
    act_raw.is_incl_mtr,
    act_raw.act_issued_cnt,
    act_raw.act_net_cnt,
    act_raw.act_refund_cnt
  FROM (
    SELECT
      base_sol.depart_date,
      CASE WHEN grp_line = 1 THEN '合计' ELSE base_sol.line END AS line,
      m.is_incl_mtr,
      sum(if(m.is_incl_mtr = '含港铁' OR base_sol.is_hk_order = 0, base_sol.solution_agent_ticket_cnt, 0)) AS act_issued_cnt,
      sum(if(m.is_incl_mtr = '含港铁' OR base_sol.is_hk_order = 0, base_sol.solution_agent_ticket_cnt - base_sol.solution_refund_ticket_cnt, 0)) AS act_net_cnt,
      sum(if(m.is_incl_mtr = '含港铁' OR base_sol.is_hk_order = 0, base_sol.solution_refund_ticket_cnt, 0)) AS act_refund_cnt
    FROM (
      SELECT
        s.depart_date,
        s.solution_business_type_cn AS line,
        s.is_hk_order,
        s.solution_agent_ticket_cnt,
        s.solution_refund_ticket_cnt
      FROM (
        SELECT
          d,
          solution_code,
          max(solution_business_type_cn) AS solution_business_type_cn,
          max(substr(solution_dpt_time, 1, 10)) AS depart_date,
          max(solution_agent_ticket_cnt) AS solution_agent_ticket_cnt,
          max(solution_refund_ticket_cnt) AS solution_refund_ticket_cnt,
          max(CASE WHEN solution_depart_station_name LIKE '%香港西九龙%' OR solution_arrival_station_name LIKE '%香港西九龙%' THEN 1 ELSE 0 END) AS is_hk_order
        FROM dws_traindb.cdm_dws_trn_ord_solution_dtl_di
        WHERE d BETWEEN '2024-12-15' AND '${zdt.addDay(-1).format("yyyy-MM-dd")}'
          AND partner_name_std = 'Ctrip.Train'
          AND solution_business_type_cn IN ('纯买', '买得到', '纯抢')
          AND solution_agent_ticket_cnt > 0
          AND substr(solution_dpt_time, 1, 10) BETWEEN '2025-01-01' AND '${zdt.addDay(-1).format("yyyy-MM-dd")}'
        GROUP BY d, solution_code
      ) s
      LEFT JOIN (
        SELECT DISTINCT d, cast(order_id AS string) AS solution_code
        FROM dws_traindb.cdm_dws_trn_ord_order_dtl_di
        WHERE d BETWEEN '2024-12-15' AND '${zdt.addDay(-1).format("yyyy-MM-dd")}'
          AND partner_name_std = 'Ctrip.Train'
          AND sync_order_type_cn = '常规同步'
      ) sync_ord
        ON s.d = sync_ord.d
        AND s.solution_code = sync_ord.solution_code
      WHERE sync_ord.solution_code IS NULL
    ) base_sol
    LATERAL VIEW explode(array(0, 1)) g AS grp_line
    LATERAL VIEW explode(array('含港铁', '不含港铁')) m AS is_incl_mtr
    GROUP BY
      base_sol.depart_date,
      CASE WHEN grp_line = 1 THEN '合计' ELSE base_sol.line END,
      m.is_incl_mtr
  ) act_raw
  LATERAL VIEW explode(array('中性', '保守', '悲观')) t AS tier
) a
  ON p.target_date = a.target_date
  AND p.line = a.line
  AND p.tier = a.tier
  AND p.is_incl_mtr = a.is_incl_mtr;
