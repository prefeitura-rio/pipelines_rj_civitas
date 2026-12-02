{{
    config(
        alias = 'ticket_resposta'
    )
}}

{%- set dias = var('painel_resposta_periodo_dias') %}
{%- set status_revisao = ['Aguardando revisao adjunto', 'Aguardando revisao administrativo'] %}
{%- set status_pendente = ['Pendente'] %}

WITH hoje AS (
    SELECT CURRENT_DATE('America/Sao_Paulo') AS data
),

periodo AS (
    SELECT
        'Atual' AS periodo_tipo,
        DATE_SUB(data, INTERVAL {{ dias - 1 }} DAY) AS periodo_inicio_data,
        data AS periodo_fim_data
    FROM hoje

    UNION ALL

    SELECT
        'Anterior',
        DATE_SUB(data, INTERVAL {{ 2 * dias - 1 }} DAY),
        DATE_SUB(data, INTERVAL {{ dias }} DAY)
    FROM hoje
),

-- Tickets do painel: sem os tipos de `painel_ticket_tipos_excluidos`.
ticket AS (
    SELECT
        id_ticket,
        status,
        criacao_datahora,
        conclusao_datahora
    FROM {{ ref('stg_app_civitas__ticket') }}
    WHERE id_ticket_tipo IS NULL
        OR id_ticket_tipo NOT IN UNNEST({{ var('painel_ticket_tipos_excluidos') }})
),

-- Tickets criados no período, pelo dia de criação em America/Sao_Paulo.
ticket_periodo AS (
    SELECT
        periodo.periodo_tipo,
        ticket.*
    FROM periodo
    INNER JOIN ticket
        ON DATE(ticket.criacao_datahora, 'America/Sao_Paulo')
            BETWEEN periodo.periodo_inicio_data AND periodo.periodo_fim_data
),

volume AS (
    SELECT
        periodo_tipo,
        COUNT(*) AS ticket_quantidade,
        COUNTIF(conclusao_datahora IS NULL) AS ticket_aberto_quantidade,
        COUNTIF(conclusao_datahora IS NOT NULL) AS ticket_concluido_quantidade,
        COUNTIF(conclusao_datahora IS NULL AND status IN UNNEST({{ status_revisao }}))
            AS ticket_aberto_revisao_quantidade,
        COUNTIF(conclusao_datahora IS NULL AND status IN UNNEST({{ status_pendente }}))
            AS ticket_aberto_pendente_quantidade
    FROM ticket_periodo
    GROUP BY periodo_tipo
),

-- Resolução: dia de criação em UTC, como no dashboard de SLA da civitas-api.
ticket_utc AS (
    SELECT
        periodo.periodo_tipo,
        ticket.id_ticket,
        ticket.criacao_datahora,
        ticket.conclusao_datahora
    FROM periodo
    INNER JOIN ticket
        ON ticket.criacao_datahora >= TIMESTAMP(periodo.periodo_inicio_data)
        AND ticket.criacao_datahora < TIMESTAMP(DATE_ADD(periodo.periodo_fim_data, INTERVAL 1 DAY))
),

resolucao AS (
    SELECT
        periodo_tipo,
        COUNT(*) AS ticket_criado_quantidade,
        COUNTIF(conclusao_datahora IS NOT NULL) AS ticket_resolvido_quantidade,
        AVG(
            IF(
                conclusao_datahora IS NOT NULL,
                TIMESTAMP_DIFF(conclusao_datahora, criacao_datahora, MICROSECOND) / 86400e6,
                NULL
            )
        ) AS resolucao_media_dias
    FROM ticket_utc
    GROUP BY periodo_tipo
),

-- SLA: serviços concluídos dentro do prazo de SLA do ticket, como no dashboard de SLA da
-- civitas-api (dia de criação em UTC).
sla AS (
    SELECT
        ticket_utc.periodo_tipo,
        COUNT(*) AS servico_concluido_quantidade,
        COUNTIF(
            TIMESTAMP_DIFF(servico.conclusao_datahora, servico.criacao_datahora, MICROSECOND) / 86400e6
                <= ticket_sla.sla_dias
        ) AS servico_sla_cumprido_quantidade
    FROM ticket_utc
    INNER JOIN {{ ref('int_ticket__sla') }} AS ticket_sla
        ON ticket_sla.id_ticket = ticket_utc.id_ticket
    INNER JOIN {{ ref('int_ticket_servico__unificado') }} AS servico
        ON servico.id_ticket = ticket_utc.id_ticket
    WHERE servico.concluido_indicador
        AND servico.conclusao_datahora IS NOT NULL
        AND servico.conclusao_datahora >= servico.criacao_datahora
    GROUP BY ticket_utc.periodo_tipo
),

-- Demandas em aberto exibidas no painel (Em revisão e Pendentes).
ticket_aberto AS (
    SELECT
        periodo_tipo,
        id_ticket
    FROM ticket_periodo
    WHERE conclusao_datahora IS NULL
        AND status IN UNNEST({{ status_revisao + status_pendente }})
),

-- Prazo das demandas em aberto: cada serviço é medido contra o próprio prazo (sla_dias),
-- da criação até a conclusão do serviço ou, se ainda não concluído, até agora.
-- Atraso do serviço mais atrasado de cada demanda (<= 0 = todos no prazo).
ticket_aberto_prazo AS (
    SELECT
        ticket_aberto.periodo_tipo,
        ticket_aberto.id_ticket,
        MAX(
            TIMESTAMP_DIFF(
                COALESCE(servico.conclusao_datahora, CURRENT_TIMESTAMP()),
                TIMESTAMP_ADD(servico.criacao_datahora, INTERVAL CAST(servico.sla_dias * 86400 AS INT64) SECOND),
                SECOND
            ) / 3600
        ) AS maior_atraso_horas
    FROM ticket_aberto
    LEFT JOIN {{ ref('int_ticket_servico__unificado') }} AS servico
        ON servico.id_ticket = ticket_aberto.id_ticket
        AND servico.sla_dias IS NOT NULL
    GROUP BY ticket_aberto.periodo_tipo, ticket_aberto.id_ticket
),

-- Atrasada: algum serviço passou do prazo. Sem serviço não há prazo: conta como no prazo,
-- para o total bater com as demandas em aberto.
prazo_aberto AS (
    SELECT
        periodo_tipo,
        COUNTIF(IFNULL(maior_atraso_horas, 0) <= 0) AS ticket_aberto_no_prazo_quantidade,
        COUNTIF(maior_atraso_horas > 0) AS ticket_aberto_atrasado_quantidade,
        AVG(IF(maior_atraso_horas > 0, maior_atraso_horas, NULL)) AS ticket_aberto_atraso_medio_horas
    FROM ticket_aberto_prazo
    GROUP BY periodo_tipo
)

SELECT
    periodo.periodo_tipo,
    periodo.periodo_inicio_data,
    periodo.periodo_fim_data,
    IFNULL(volume.ticket_quantidade, 0) AS ticket_quantidade,
    IFNULL(volume.ticket_aberto_quantidade, 0) AS ticket_aberto_quantidade,
    IFNULL(volume.ticket_concluido_quantidade, 0) AS ticket_concluido_quantidade,
    IFNULL(volume.ticket_aberto_revisao_quantidade, 0) AS ticket_aberto_revisao_quantidade,
    IFNULL(volume.ticket_aberto_pendente_quantidade, 0) AS ticket_aberto_pendente_quantidade,
    SAFE_DIVIDE(resolucao.ticket_resolvido_quantidade, resolucao.ticket_criado_quantidade) * 100
        AS resolucao_taxa,
    resolucao.resolucao_media_dias,
    SAFE_DIVIDE(sla.servico_sla_cumprido_quantidade, sla.servico_concluido_quantidade) * 100
        AS sla_cumprido_percentual,
    IFNULL(prazo_aberto.ticket_aberto_no_prazo_quantidade, 0) AS ticket_aberto_no_prazo_quantidade,
    IFNULL(prazo_aberto.ticket_aberto_atrasado_quantidade, 0) AS ticket_aberto_atrasado_quantidade,
    prazo_aberto.ticket_aberto_atraso_medio_horas
FROM periodo
LEFT JOIN volume USING (periodo_tipo)
LEFT JOIN resolucao USING (periodo_tipo)
LEFT JOIN sla USING (periodo_tipo)
LEFT JOIN prazo_aberto USING (periodo_tipo)
