{{
    config(
        materialized='table'
    )
}}

SELECT
  record_id,
  TRIM(mascara) AS codigo_camera,
  endereco,
  TRIM(ip_da_camera) AS host,
  UPPER(TRIM(modelo)) AS modelo,
  UPPER(TRIM(vms_ou_sentry)) AS sistema,
  SAFE_CAST(TRIM(latitude) AS FLOAT64) AS latitude,
  SAFE_CAST(TRIM(longitude) AS FLOAT64) AS longitude,
  IF(UPPER(TRIM(status_da_camera)) = 'ONLINE', 'ONLINE', 'OFFLINE') AS status,
  UPPER(camera_furtada) = 'SIM' AS camera_furtada,
  DATE(SAFE.TIMESTAMP(data_da_identificacao_do_furto)) AS data_furto,
  COALESCE(SAFE.PARSE_DATE('%d/%m/%Y', data_de_implantacao_da_camera), DATE(SAFE.TIMESTAMP(data_de_implantacao_da_camera))) AS data_implantacao,
  COALESCE(SAFE.PARSE_DATE('%d/%m/%Y', data_da_aprovacao_rdo), DATE(SAFE.TIMESTAMP(data_da_aprovacao_rdo))) AS data_aprovacao_rdo,
  TIMESTAMP_TRUNC(SAFE_CAST(updated_at AS TIMESTAMP), SECOND) AS updated_at,
  timestamp_insercao
FROM {{ source('stg_cerco_digital', 'cameras_civitas') }}
WHERE timestamp_insercao >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 60 DAY)
  AND ((REGEXP_CONTAINS(TRIM(mascara), r'^[0-9PST]{7}$') AND UPPER(TRIM(vms_ou_sentry)) = 'VMS') OR REGEXP_CONTAINS(TRIM(mascara), r'^[0-9]{7}$'))
  AND REGEXP_CONTAINS(TRIM(ip_da_camera), r'^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$')
  AND UPPER(TRIM(modelo)) IN ('FIXA', 'PTZ', 'PANORÂMICA', 'LPR')
  AND UPPER(TRIM(vms_ou_sentry)) IN ('VMS', 'SENTRY')
  AND SAFE_CAST(TRIM(latitude) AS FLOAT64) IS NOT NULL
  AND SAFE_CAST(TRIM(longitude) AS FLOAT64) IS NOT NULL
QUALIFY ROW_NUMBER() OVER(PARTITION BY TRIM(mascara) ORDER BY updated_at DESC) = 1
