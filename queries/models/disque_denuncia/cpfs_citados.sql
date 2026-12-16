{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        unique_key=['cpf', 'id_denuncia'],
        cluster_by = ["cpf"]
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
      UPPER(relato) AS relato,
      data_denuncia,
      timestamp_insercao
    FROM {{ ref('denuncias') }}
    WHERE relato IS NOT NULL
    {% if is_incremental() %}
    AND timestamp_insercao >= COALESCE(
      (SELECT max_timestamp_insercao FROM max_timestamp),
      DATETIME '1900-01-01 00:00:00'
    )
    {% endif %}
  ),
  cpfs_extraidos AS (
    SELECT
      id_denuncia,
      numero_denuncia,
      data_denuncia,
      timestamp_insercao,
      REGEXP_EXTRACT_ALL(
        relato,
        r"""\bCPF[^0-9]{0,15}([0-9]{3}[. ]?[0-9]{3}[. ]?[0-9]{3}[-. ]?[0-9]{2})"""
      ) AS cpfs
    FROM relatos
  )

SELECT
  REGEXP_REPLACE(cpf, r'\D', '') AS cpf,
  id_denuncia,
  numero_denuncia,
  data_denuncia,
  timestamp_insercao
FROM cpfs_extraidos
CROSS JOIN UNNEST(cpfs) AS cpf
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY id_denuncia, REGEXP_REPLACE(cpf, r'\D', '')
  ORDER BY timestamp_insercao DESC, data_denuncia DESC, numero_denuncia
) = 1
