{{
    config(
        alias = 'servico_categoria'
    )
}}

WITH periodo AS (
    -- 7 dias operacionais completos (07:00 às 07:00, America/Sao_Paulo) e os 7 anteriores.
    SELECT
        'Atual' AS periodo_tipo,
        {{ inicio_dia_operacional(7) }} AS periodo_inicio_datahora,
        {{ inicio_dia_operacional(0) }} AS periodo_fim_datahora

    UNION ALL

    SELECT
        'Anterior',
        {{ inicio_dia_operacional(14) }},
        {{ inicio_dia_operacional(7) }}
),

-- Tickets do painel: todas as equipes, sem os tipos de `painel_ticket_tipos_excluidos`.
ticket AS (
    SELECT
        id_ticket,
        criacao_datahora,
        conclusao_datahora
    FROM {{ ref('stg_app_civitas__ticket') }}
    WHERE id_ticket_tipo IS NULL
        OR id_ticket_tipo NOT IN UNNEST({{ var('painel_ticket_tipos_excluidos') }})
),

-- Tickets ativos em algum momento do período: criados antes do fim e
-- ainda abertos ou concluídos depois do início.
ticket_periodo AS (
    SELECT
        periodo.periodo_tipo,
        ticket.id_ticket
    FROM periodo
    INNER JOIN ticket
        ON ticket.criacao_datahora < periodo.periodo_fim_datahora
        AND (
            ticket.conclusao_datahora IS NULL
            OR ticket.conclusao_datahora >= periodo.periodo_inicio_datahora
        )
),

-- Conta serviços: um ticket com dois serviços da mesma categoria conta dois.
contagem AS (
    SELECT
        ticket_periodo.periodo_tipo,
        servico.servico_categoria,
        COUNT(*) AS servico_quantidade
    FROM ticket_periodo
    INNER JOIN {{ ref('int_ticket_servico__unificado') }} AS servico
        ON servico.id_ticket = ticket_periodo.id_ticket
    GROUP BY ticket_periodo.periodo_tipo, servico.servico_categoria
),

categoria AS (
    SELECT DISTINCT servico_categoria
    FROM {{ ref('int_ticket_servico__unificado') }}
)

-- Grade completa (período x categoria), com zero onde não há serviços.
SELECT
    periodo.periodo_tipo,
    periodo.periodo_inicio_datahora,
    periodo.periodo_fim_datahora,
    categoria.servico_categoria,
    IFNULL(contagem.servico_quantidade, 0) AS servico_quantidade
FROM periodo
CROSS JOIN categoria
LEFT JOIN contagem
    ON contagem.periodo_tipo = periodo.periodo_tipo
    AND contagem.servico_categoria = categoria.servico_categoria
