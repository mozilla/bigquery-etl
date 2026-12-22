CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.sumo_metrics_derived.sumo_zendesk_sla_kpis`
AS
-- SLA KPI components aggregated from zendesk_ticket_sla_v1.
--
-- Resolved-ticket metrics (tickets_resolved, one_touch_tickets, satisfied_surveys,
-- rated_surveys) are gated to resolution_status = 'Resolved' and attributed to
-- resolved_date (mirrors Zendesk Explore). TTFR metrics (replied_tickets,
-- first_reply_business_minutes_sum) include unresolved tickets so TTFR reflects
-- every replied ticket; rows for unresolved tickets have resolved_date IS NULL.
-- full_resolution_business_minutes_sum is effectively resolved-only because
-- full_resolution_time_business_minutes is NULL for unresolved tickets in the
-- base table.
--
-- Exposes sum/count component columns rather than precomputed rates so the
-- KPIs remain correct under any downstream filter or grouping. Compute as:
--   FCR %        = SUM(one_touch_tickets)                    / NULLIF(SUM(tickets_resolved), 0) * 100
--   CSAT %       = SUM(satisfied_surveys)                    / NULLIF(SUM(rated_surveys),     0) * 100
--   Avg TTFR min = SUM(first_reply_business_minutes_sum)     / NULLIF(SUM(replied_tickets),   0)
--   Avg TRT min  = SUM(full_resolution_business_minutes_sum) / NULLIF(SUM(tickets_resolved), 0)
--   First reply SLA % = SUM(first_reply_sla_met_tickets) / NULLIF(SUM(first_reply_sla_eligible_tickets), 0) * 100
--
-- First-reply SLA counts are per ticket (attribute by ticket_created_date) and cover
-- every SLA policy; filter sla_policy_title to report one policy, e.g.
-- 'Mozilla Support SLA'. Eligible = replied (met or breached) plus unreplied
-- tickets already past target.
WITH non_excluded_tickets AS (
  SELECT
    DATE(full_resolution_at) AS resolved_date,
    ticket_created_date,
    product,
    automation_category,
    sla_policy_title,
    priority,
    resolution_status = 'Resolved' AS is_resolved,
    is_one_touch,
    rating_category,
    survey_responded,
    first_reply_time_business_minutes,
    full_resolution_time_business_minutes,
    first_reply_sla_status,
    is_first_reply_sla_met
  FROM
    `moz-fx-data-shared-prod.sumo_metrics_derived.zendesk_ticket_sla_v1`
  WHERE
    NOT is_excluded_from_sla
)
SELECT
  resolved_date,
  ticket_created_date,
  product,
  automation_category,
  sla_policy_title,
  priority,
  COUNTIF(is_resolved) AS tickets_resolved,
  COUNTIF(is_resolved AND is_one_touch = 1) AS one_touch_tickets,
  COUNTIF(is_resolved AND rating_category = 'good') AS satisfied_surveys,
  COUNTIF(is_resolved AND survey_responded) AS rated_surveys,
  -- TTFR denominator: not every ticket has a first agent reply (auto-solved
  -- tickets can resolve without one), so use a dedicated count.
  COUNTIF(first_reply_time_business_minutes IS NOT NULL) AS replied_tickets,
  SUM(first_reply_time_business_minutes) AS first_reply_business_minutes_sum,
  SUM(full_resolution_time_business_minutes) AS full_resolution_business_minutes_sum,
  COUNTIF(is_first_reply_sla_met IS NOT NULL) AS first_reply_sla_eligible_tickets,
  COUNTIF(is_first_reply_sla_met) AS first_reply_sla_met_tickets,
  COUNTIF(first_reply_sla_status = 'Pending') AS first_reply_sla_pending_tickets
FROM
  non_excluded_tickets
GROUP BY
  resolved_date,
  ticket_created_date,
  product,
  automation_category,
  sla_policy_title,
  priority
