{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['cpf', 'id_denuncia'],
        partition_by={
            "field": "data_denuncia",
            "data_type": "datetime",
            "granularity": "month",
        },
        cluster_by = ["cpf"]
    )
}}

WITH
  {% if is_incremental() %}
  max_data_denuncia AS (
  SELECT
    MAX(data_denuncia) AS max_datahora
  FROM
    {{ this }}
  ),
  {% endif %}

  relatos AS (
    SELECT
      id_denuncia,
      numero_denuncia,
      UPPER(relato) AS relato,
      data_denuncia
    FROM {{ ref('denuncias') }}
    WHERE relato IS NOT NULL
    {% if is_incremental() %}
    AND data_denuncia >= (SELECT max_datahora FROM max_data_denuncia)
    {% endif %}
  ),
  cpfs_extraidos AS (
    SELECT
      id_denuncia,
        REGEXP_EXTRACT_ALL(
          relato,
           r"""\bCPF[^0-9]{0,15}([0-9]{3}[. ]?[0-9]{3}[. ]?[0-9]{3}[-. ]?[0-9]{2})""") AS cpfs
    FROM
      relatos
  )
  
  SELECT
    REGEXP_REPLACE(cpf, r'\D','') AS cpf,
    a.id_denuncia,
    a.numero_denuncia,
    a.data_denuncia 
  FROM relatos AS a
  LEFT JOIN cpfs_extraidos b
  ON a.id_denuncia = b.id_denuncia
  LEFT JOIN UNNEST(cpfs) AS cpf
  WHERE COALESCE(REGEXP_REPLACE(cpf, r'\D',''), '') != '' 