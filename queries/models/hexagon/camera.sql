{{
    config(
        materialized='table',
        alias='camera'
    )
}}
-- Tabela de câmeras do VMS Hexagon dc3
WITH ultima_carga AS (
  SELECT MAX(timestamp_insercao) AS timestamp_ultima_carga
  FROM {{ source('hexagon_staging', 'camera') }}
)

SELECT
  entity_id,
  entity_name,
  codigo_camera,
  IF(TIMESTAMP_DIFF(timestamp_ultima_carga, timestamp_insercao, HOUR) > 60, '1', status_code) AS status_code,
  IF(TIMESTAMP_DIFF(timestamp_ultima_carga, timestamp_insercao, HOUR) > 60, CONCAT('Não retorna dados desde ', DATE(timestamp_insercao)), status_description) AS status_description,
  timestamp_insercao
FROM {{ source('hexagon_staging', 'camera') }}
CROSS JOIN ultima_carga
WHERE timestamp_insercao >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 45 DAY)
QUALIFY ROW_NUMBER() OVER(PARTITION BY entity_id ORDER BY timestamp_insercao DESC) = 1    --Filtrar entity_id com 2 ou mais codigo_camera
        AND ROW_NUMBER() OVER(PARTITION BY codigo_camera ORDER BY timestamp_insercao DESC) = 1 --Filtrar codigo_camera com 2 ou mais entity_id
