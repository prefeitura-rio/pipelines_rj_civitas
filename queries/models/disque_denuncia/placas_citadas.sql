{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        unique_key=['placa', 'id_denuncia'],
        cluster_by = ["placa"]
    )
}}

WITH
  {% if is_incremental() %}
  max_timestamp AS (
    SELECT MAX(timestamp_insercao) AS max_timestamp_insercao
    FROM {{ this }}
  ),
  {% endif %}

  relatos AS (
    SELECT
      id_denuncia,
      numero_denuncia,
      data_denuncia,
      timestamp_insercao,
      relato,
      UPPER(relato) AS relato_maiusculo
    FROM {{ ref('denuncias') }}
    WHERE relato IS NOT NULL
    {% if is_incremental() %}
    AND (
      timestamp_insercao IS NULL
      OR timestamp_insercao >= COALESCE(
        (SELECT max_timestamp_insercao FROM max_timestamp),
        DATETIME '1900-01-01 00:00:00'
      )
    )
    {% endif %}
  ),
  candidatos AS (
    SELECT
      r.*,
      candidato,
      ocorrencia,

      -- Posição inicial da ocorrência, contando a partir de 1.
      REGEXP_INSTR(
        relato_maiusculo,
        r'[A-Z]{3}[ -]?[0-9OI][A-Z0-9][ -]?[0-9OI]{2}',
        1,
        ocorrencia + 1) AS posicao
    FROM relatos AS r
    CROSS JOIN
      UNNEST(
        REGEXP_EXTRACT_ALL(
          relato_maiusculo,
          r'[A-Z]{3}[ -]?[0-9OI][A-Z0-9][ -]?[0-9OI]{2}')) AS candidato
      WITH OFFSET AS ocorrencia
  ),
  contexto AS (
    SELECT
      *,

      -- Remove espaços e hífens para tratar as posições da placa.
      REGEXP_REPLACE(candidato, r'[ -]', '') AS placa_sem_separador,
      SUBSTR(
        relato_maiusculo,
        GREATEST(1, posicao - 40),
        LEAST(40, posicao - 1)) AS texto_antes_40,
      SUBSTR(
        relato_maiusculo,
        GREATEST(1, posicao - 80),
        LEAST(80, posicao - 1)) AS texto_antes_80,
      IF(posicao > 1, SUBSTR(relato_maiusculo, posicao - 1, 1), '')
        AS caractere_anterior,
      SUBSTR(relato_maiusculo, posicao + LENGTH(candidato), 1)
        AS caractere_posterior,
      SUBSTR(relato_maiusculo, posicao + LENGTH(candidato), 2)
        AS dois_caracteres_posteriores
    FROM candidatos
  ),
  classificados AS (
    SELECT
      *,
      CASE
        -- "PLACA", "PLACAS", "PLA" ou "PLAS" antes da candidata.
        WHEN
          REGEXP_CONTAINS(
            texto_antes_40,
            r'\bPLA(?:CA)?S?\b[^.;]{0,28}$')
          THEN 'alta'
        WHEN
          SUBSTR(placa_sem_separador, 1, 3)
            NOT IN (
              'DAS', 'ANO', 'ANT', 'AUX', 'NIO', 'RIO', 'MER', 'PCX', 'COV',
              'LEI', 'CIA', 'DOS', 'NAS', 'AOS', 'PRA', 'POR', 'QUE', 'UMA',
              'DIA', 'ATE', 'SAO', 'RUA', 'CEP', 'TEL', 'CEL', 'BLO', 'APT',
              'LOT', 'QDA', 'FAN', 'XRE', 'CBR', 'POP', 'BIZ', 'YBR', 'GOL',
              'UNO', 'KAS', 'HRS', 'MES', 'SET', 'OUT', 'NOV', 'DEZ', 'JAN',
              'FEV', 'MAR', 'ABR', 'MAI', 'JUN', 'JUL', 'AGO', 'RAM', 'BOX',
              'LTA', 'CAP', 'CPF', 'RGS', 'APS')
          AND (
            STRPOS(candidato, '-') > 0
            OR REGEXP_CONTAINS(
              texto_antes_80,
              r'\b(?:AUTO|CARRO|AUTOM[OÓ]VEL|VE[IÍ]CULO|MOTO|MOTOCICLETA|CAMINH[ÃA]O|VAN|KOMBI|[ÔO]NIBUS|PICK.?UP|PICAPE|CAMIONETE|CAMINHONETE|UTILIT[ÁA]RIO|SUV)S?\b[^.]{0,70}$'))
          THEN 'media'
        ELSE NULL
        END AS confianca
    FROM contexto

    -- Evita candidatos colados a letras, números ou pontos
    -- nas condições equivalentes ao padrão de origem.
    WHERE
      NOT REGEXP_CONTAINS(
        caractere_anterior,
        r'[A-ZÀ-ÖØ-Þ0-9.]')
      AND NOT REGEXP_CONTAINS(
        caractere_posterior,
        r'[A-ZÀ-ÖØ-Þ0-9]')
      AND NOT REGEXP_CONTAINS(
        dois_caracteres_posteriores,
        r'^\.[0-9]')
  ),
  normalizados AS (
    SELECT
      id_denuncia,
      numero_denuncia,
      data_denuncia,
      timestamp_insercao,
      relato,
      CONCAT(
        SUBSTR(placa_sem_separador, 1, 3),
        REPLACE(
          REPLACE(SUBSTR(placa_sem_separador, 4, 1), 'O', '0'), 'I', '1'),
        SUBSTR(placa_sem_separador, 5, 1),
        REPLACE(
          REPLACE(SUBSTR(placa_sem_separador, 6, 2), 'O', '0'), 'I', '1'))
        AS placa,
      candidato,
      posicao,
      confianca
    FROM classificados
    WHERE confianca IS NOT NULL
  )

SELECT
  placa,
  id_denuncia,
  numero_denuncia,
  data_denuncia,
  timestamp_insercao,
  candidato AS trecho_original
FROM normalizados

-- Se a mesma placa aparecer mais de uma vez na denúncia,
-- mantém a de confiança alta; em empate, a primeira.
QUALIFY
  ROW_NUMBER()
    OVER (
      PARTITION BY id_denuncia, placa
      ORDER BY
        CASE WHEN confianca = 'alta' THEN 0 ELSE 1 END,
        posicao
    )
  = 1