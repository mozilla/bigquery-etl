CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.llm_proxy_billing_derived.vertex_cost`
AS
SELECT
  b.invoice.month AS invoice_month,
  b.project.id AS project_id,
  b.service.description AS service,
  IF(
    REGEXP_CONTAINS(
      LOWER(
        CONCAT(IFNULL(b.sku.description, ''), ' ', IFNULL(b.consumption_model.description, ''))
      ),
      r'provisioned'
    ),
    'provisioned_throughput',
    'llm'
  ) AS category,
  b.currency,
  SUM(CAST(b.cost AS NUMERIC)) AS cost_before_credits,
  SUM(COALESCE((SELECT SUM(CAST(c.amount AS NUMERIC)) FROM UNNEST(b.credits) AS c), 0)) AS credits,
FROM
  `moz-fx-billing-212017.billing.gcp_billing_export_v1_01E7D5_97288E_E2EBA0` AS b
WHERE
  b.project.id IN ('moz-fx-llm-proxy-prod-b0b8', 'moz-fx-llm-proxy-nonprod-fd0e')
  AND REGEXP_CONTAINS(LOWER(b.service.description), r'vertex|mistral')
-- Invoice month includes corrections and late charges for earlier usage.
GROUP BY
  invoice_month,
  project_id,
  service,
  category,
  currency
