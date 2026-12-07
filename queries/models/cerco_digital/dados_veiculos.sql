{{
    config(
        tags = ['hourly'],
        materialized = 'incremental',
        incremental_strategy='merge',
        unique_key=['placa'],
        cluster_by=['placa'],
        partition_by={
            "field": "hash_placa",
            "data_type": "int64",
            "range": {
                "start": 0,
                "end": 3001,
                "interval": 1
            }
        },
        merge_exclude_columns=['datahora_primeira_insercao']
    )
}}

{% set last_datahora = '2026-08-01 03:00:00' %}

{% if is_incremental() and execute %}

    {% set watermark_query %}
        SELECT MAX(datahora_ultima_deteccao)
        FROM {{ this }}
        WHERE hash_placa = 3000
    {% endset %}

    {% set result = run_query(watermark_query) %}

    {% if result.rows[0][0] is not none %}
        {% set last_datahora = result.rows[0][0] %}
    {% endif %}

{% endif %}

WITH dados_novos AS (
    SELECT
        placa,
        tipo_veiculo_prf,
        cor_veiculo_prf,
        marca_modelo_prf,
        ano_modelo_prf,
        ano_fabricacao_prf,
        CURRENT_TIMESTAMP() AS datahora_primeira_insercao,
        datahora AS datahora_ultima_deteccao,
        ABS(MOD(FARM_FINGERPRINT(placa), 3000)) AS hash_placa
    --FROM {{ source('lpr', 'readings_raw') }}
    FROM `rj-civitas.lpr.readings_*` --TODO: AJUSTAR QUANDO FOR SUBIR
    WHERE
    COALESCE(tipo_veiculo_prf, '') != '' AND
    COALESCE(placa, '') != '' AND
    datahora >= TIMESTAMP('{{ last_datahora }}')

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY placa
        ORDER BY datahora DESC
    ) = 1
)

SELECT * FROM dados_novos

UNION ALL

SELECT
    'last_datahora' AS placa,
    CAST(NULL AS STRING) AS tipo_veiculo_prf,
    CAST(NULL AS STRING) AS cor_veiculo_prf,
    CAST(NULL AS STRING) AS marca_modelo_prf,
    CAST(NULL AS INT64) AS ano_modelo_prf,
    CAST(NULL AS INT64) AS ano_fabricacao_prf,
    CURRENT_TIMESTAMP() AS datahora_primeira_insercao,
    MAX(a.datahora_ultima_deteccao) AS datahora_ultima_deteccao,
    3000 AS hash_placa
FROM dados_novos a
HAVING MAX(a.datahora_ultima_deteccao) IS NOT NULL
