-- =============================================================
-- Camada GOLD: Consolidação de marts analíticos por competência
-- =============================================================

-- 1. Gastos agregados por Partido e UF
DELETE FROM gold.agg_gastos_partido_uf
WHERE ano = %(ano)s AND mes = %(mes)s;

INSERT INTO gold.agg_gastos_partido_uf (
    ano,
    mes,
    sigla_partido,
    sigla_uf,
    qtd_deputados,
    qtd_despesas,
    total_valor_documento,
    total_valor_glosa,
    total_valor_liquido,
    ticket_medio,
    updated_at
)
SELECT
    f.ano,
    f.mes,
    d.sigla_partido,
    d.sigla_uf,
    COUNT(DISTINCT f.deputado_id) AS qtd_deputados,
    COUNT(*) AS qtd_despesas,
    ROUND(SUM(f.valor_documento), 2) AS total_valor_documento,
    ROUND(SUM(f.valor_glosa), 2) AS total_valor_glosa,
    ROUND(SUM(f.valor_liquido), 2) AS total_valor_liquido,
    ROUND(AVG(f.valor_liquido), 2) AS ticket_medio,
    NOW() AS updated_at
FROM silver.fato_despesas f
INNER JOIN silver.dim_deputados d
    ON d.deputado_id = f.deputado_id
WHERE f.ano = %(ano)s AND f.mes = %(mes)s
GROUP BY f.ano, f.mes, d.sigla_partido, d.sigla_uf;

-- 2. Ranking por tipo de despesa e participação percentual
DELETE FROM gold.agg_gastos_tipo_despesa
WHERE ano = %(ano)s AND mes = %(mes)s;

INSERT INTO gold.agg_gastos_tipo_despesa (
    ano,
    mes,
    tipo_despesa,
    qtd_despesas,
    total_valor_liquido,
    percentual_total,
    updated_at
)
WITH base AS (
    SELECT
        ano,
        mes,
        tipo_despesa,
        COUNT(*) AS qtd_despesas,
        ROUND(SUM(valor_liquido), 2) AS total_valor_liquido
    FROM silver.fato_despesas
    WHERE ano = %(ano)s AND mes = %(mes)s
    GROUP BY ano, mes, tipo_despesa
)
SELECT
    ano,
    mes,
    tipo_despesa,
    qtd_despesas,
    total_valor_liquido,
    CASE
        WHEN SUM(total_valor_liquido) OVER () > 0
            THEN ROUND((total_valor_liquido / SUM(total_valor_liquido) OVER ()) * 100, 2)
        ELSE 0.00
    END AS percentual_total,
    NOW() AS updated_at
FROM base;

-- 3. Top deputados e principal fornecedor no período
DELETE FROM gold.agg_top_deputados_fornecedores
WHERE ano = %(ano)s AND mes = %(mes)s;

INSERT INTO gold.agg_top_deputados_fornecedores (
    ano,
    mes,
    deputado_id,
    nome_deputado,
    sigla_partido,
    sigla_uf,
    qtd_despesas,
    qtd_fornecedores_distintos,
    total_valor_liquido,
    top_fornecedor,
    updated_at
)
WITH fornecedor_rank AS (
    SELECT
        deputado_id,
        nome_fornecedor,
        SUM(valor_liquido) AS total_fornecedor,
        ROW_NUMBER() OVER (
            PARTITION BY deputado_id
            ORDER BY SUM(valor_liquido) DESC, nome_fornecedor ASC
        ) AS rn
    FROM silver.fato_despesas
    WHERE ano = %(ano)s AND mes = %(mes)s
    GROUP BY deputado_id, nome_fornecedor
)
SELECT
    f.ano,
    f.mes,
    f.deputado_id,
    d.nome AS nome_deputado,
    d.sigla_partido,
    d.sigla_uf,
    COUNT(*) AS qtd_despesas,
    COUNT(DISTINCT f.nome_fornecedor) AS qtd_fornecedores_distintos,
    ROUND(SUM(f.valor_liquido), 2) AS total_valor_liquido,
    MAX(CASE WHEN fr.rn = 1 THEN fr.nome_fornecedor END) AS top_fornecedor,
    NOW() AS updated_at
FROM silver.fato_despesas f
INNER JOIN silver.dim_deputados d
    ON d.deputado_id = f.deputado_id
LEFT JOIN fornecedor_rank fr
    ON fr.deputado_id = f.deputado_id AND fr.rn = 1
WHERE f.ano = %(ano)s AND f.mes = %(mes)s
GROUP BY f.ano, f.mes, f.deputado_id, d.nome, d.sigla_partido, d.sigla_uf;
