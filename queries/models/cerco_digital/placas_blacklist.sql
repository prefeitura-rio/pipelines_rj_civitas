{{
    config(
        tags = ['monthly'],
        materialized='incremental',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        unique_key=['placa'],
        cluster_by=['placa']
    )
}}

WITH
--BASE
  leituras AS (
    SELECT
      placa,
      empresa,
      datahora,
      id_ponto_coleta,
      camera_numero,
      camera_latitude,
      camera_longitude
    FROM {{ ref('vw_all_readings_pre_filter') }}
    WHERE
      REGEXP_CONTAINS(placa, r'^[A-Z]{3}[0-9][A-Z0-9][0-9]{2}$')
      AND datahora >= TIMESTAMP_SUB(
        TIMESTAMP(CURRENT_DATE('America/Sao_Paulo')), INTERVAL 30 DAY)
  ),


  --SUSPEITAS DE CLONE EXCESSIVAS
  leituras_pares AS (
    SELECT
      placa,
      datahora AS datahora_posterior,
      id_ponto_coleta AS ponto_posterior,
      camera_numero AS camera_posterior,
      camera_latitude AS latitude_posterior,
      camera_longitude AS longitude_posterior,
      LAG(datahora)
        OVER (
          PARTITION BY placa ORDER BY datahora, id_ponto_coleta, camera_numero
        ) AS datahora_anterior,
      LAG(id_ponto_coleta)
        OVER (
          PARTITION BY placa ORDER BY datahora, id_ponto_coleta, camera_numero
        ) AS ponto_anterior,
      LAG(camera_numero)
        OVER (
          PARTITION BY placa ORDER BY datahora, id_ponto_coleta, camera_numero
        ) AS camera_anterior,
      LAG(camera_latitude)
        OVER (
          PARTITION BY placa ORDER BY datahora, id_ponto_coleta, camera_numero
        ) AS latitude_anterior,
      LAG(camera_longitude)
        OVER (
          PARTITION BY placa ORDER BY datahora, id_ponto_coleta, camera_numero
        ) AS longitude_anterior
    FROM leituras
  ),
  pares_consecutivos AS (
    SELECT
      placa,
      datahora_anterior,
      datahora_posterior,
      ponto_anterior,
      ponto_posterior,
      camera_anterior,
      camera_posterior,
      ST_GEOGPOINT(longitude_anterior, latitude_anterior)
        AS geolocation_anterior,
      ST_GEOGPOINT(longitude_posterior, latitude_posterior)
        AS geolocation_posterior,
      SAFE_DIVIDE(
        ST_DISTANCE(
          ST_GEOGPOINT(longitude_anterior, latitude_anterior),
          ST_GEOGPOINT(longitude_posterior, latitude_posterior)),
        1000.0) AS distancia_km,
      SAFE_DIVIDE(
        TIMESTAMP_DIFF(datahora_posterior, datahora_anterior, SECOND), 3600.0)
        AS delta_horas
    FROM leituras_pares
    WHERE
      datahora_anterior IS NOT NULL
      AND TIMESTAMP_DIFF(datahora_posterior, datahora_anterior, SECOND) > 0
      AND ponto_anterior IS NOT NULL
      AND ponto_anterior != ponto_posterior
      AND camera_anterior != camera_posterior
  ),
  pares_suspeitos AS (
    SELECT
      CONCAT(
        placa,
        ponto_anterior,
        ponto_posterior,
        CAST(datahora_anterior AS STRING),
        CAST(datahora_posterior AS STRING)) AS id,
      placa,
      DATE(datahora_posterior, 'America/Sao_Paulo') AS data_dia,
      datahora_anterior,
      datahora_posterior,
      ponto_anterior,
      ponto_posterior,
      camera_anterior,
      camera_posterior,
      geolocation_anterior,
      geolocation_posterior,
      distancia_km,
      delta_horas,
      SAFE_DIVIDE(distancia_km, delta_horas) AS velocidade_implicita_kmh
    FROM pares_consecutivos
    WHERE
      distancia_km >= 1  -- Thresholhd distância mínima entre detecções
      AND SAFE_DIVIDE(distancia_km, delta_horas)
        >= 110  -- Thresholhd velocidade implícita mínima entre detecções
      AND DATE(datahora_anterior, 'America/Sao_Paulo')
        = DATE(datahora_posterior, 'America/Sao_Paulo')
  ),
  top_pares_suspeitos AS (
    SELECT placa, COUNT(*) AS pares_suspeitos
    FROM pares_suspeitos
    GROUP BY placa
    HAVING pares_suspeitos >= 500
  ),


--LEITURAS EM APENAS UMA FONTE
pontos_elegiveis AS (
  SELECT
    a.id_ponto_coleta,
    COUNT(DISTINCT b.id_ponto_coleta) AS vizinhos
  FROM `rj-civitas.cerco_digital.ponto_coleta_lpr` a
  LEFT JOIN `rj-civitas.cerco_digital.ponto_coleta_lpr` b
  ON ST_DWITHIN(
        ST_GEOGPOINT(a.longitude, a.latitude),
        ST_GEOGPOINT(b.longitude, b.latitude),
        200
      ) 
      AND a.id_ponto_coleta != b.id_ponto_coleta
      AND a.origem_equipamento != b.origem_equipamento
  GROUP BY a.id_ponto_coleta
  HAVING vizinhos > 1
),

leituras_agrupadas_ponto_coleta AS (
  SELECT
    a.placa,
    a.empresa,
    a.id_ponto_coleta,
    a.camera_latitude,
    a.camera_longitude,
    COUNT(*) AS qtd_leituras
  FROM leituras a
  JOIN pontos_elegiveis b
  ON a.id_ponto_coleta = b.id_ponto_coleta
  WHERE empresa != 'GABRIEL' --Possui câmeras em áreas pouco capilarizadas
  GROUP BY
    placa,
    empresa,
    id_ponto_coleta,
    camera_latitude,
    camera_longitude
),

estatisticas_pontos as (
SELECT
  *,
  COUNT(DISTINCT id_ponto_coleta) OVER(PARTITION BY placa) as pontos_coleta,
  SUM(qtd_leituras) OVER (
    PARTITION BY placa, id_ponto_coleta
  ) AS leituras_ponto,
  SUM(qtd_leituras) OVER (
    PARTITION BY placa, empresa
  ) AS leituras_empresa,
  SUM(qtd_leituras) OVER (
    PARTITION BY placa
  ) AS total_leituras
FROM leituras_agrupadas_ponto_coleta
),

placas_elegiveis AS (
  SELECT DISTINCT
    placa,
    empresa,
    leituras_empresa,
    total_leituras,
    pontos_coleta
  FROM estatisticas_pontos
  WHERE total_leituras >= 1000 AND leituras_empresa / total_leituras >= 0.99
),

vizinhos_por_ponto AS (
  SELECT
    elegivel.placa,
    elegivel.empresa,
    vizinho.id_ponto_coleta AS ponto_vizinho,
    MAX(vizinho.leituras_ponto) AS leituras_vizinho
  FROM placas_elegiveis AS elegivel
  INNER JOIN estatisticas_pontos AS origem
    ON origem.placa = elegivel.placa
    AND origem.empresa = elegivel.empresa
  INNER JOIN estatisticas_pontos AS vizinho
    ON vizinho.placa = origem.placa
    AND vizinho.empresa != origem.empresa
    AND ST_DWITHIN(
      ST_GEOGPOINT(origem.camera_longitude, origem.camera_latitude),
      ST_GEOGPOINT(vizinho.camera_longitude, vizinho.camera_latitude),
      200
    )
  GROUP BY
    elegivel.placa,
    elegivel.empresa,
    ponto_vizinho
),

totais_vizinhos AS (
  SELECT
    placa,
    empresa,
    SUM(leituras_vizinho) AS leituras_vizinhos
  FROM vizinhos_por_ponto
  GROUP BY placa, empresa
)



SELECT
  elegivel.placa,
  'automática' AS tipo_insercao,
  CURRENT_DATE() AS data_insercao
FROM placas_elegiveis AS elegivel
LEFT JOIN totais_vizinhos AS vizinhos
  ON vizinhos.placa = elegivel.placa
  AND vizinhos.empresa = elegivel.empresa
WHERE COALESCE(leituras_vizinhos, 0) = 0 AND pontos_coleta >= 15

UNION DISTINCT

SELECT
  placa,
  'automática' AS tipo_insercao,
  CURRENT_DATE() AS data_insercao
FROM top_pares_suspeitos
