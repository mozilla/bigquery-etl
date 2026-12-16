CREATE OR REPLACE VIEW
  `moz-fx-data-shared-prod.mozcloud.dns_threat_events`
AS
SELECT
  *
FROM
  `moz-fx-data-shared-prod.dns_armor_syndicate.networksecurity_googleapis_com_dns_threat_events`
