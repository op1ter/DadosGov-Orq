-- =============================================================
-- Camada SILVER: Limpeza, tipagem estrita e deduplicação
-- =============================================================

INSERT INTO silver.dim_deputados (
    deputado_id,
    nome,
    sigla_partido,
    sigla_uf,
    id_legislatura,
    email,
    url_foto,
    updated_at
)
SELECT
    r.deputado_id,
    COALESCE(NULLIF(TRIM(r.payload->>'nome'), ''), 'SEM NOME') AS nome,
    COALESCE(NULLIF(UPPER(TRIM(r.payload->>'siglaPartido')), ''), 'SEM PARTIDO') AS sigla_partido,
    COALESCE(NULLIF(UPPER(TRIM(r.payload->>'siglaUf')), ''), 'ND') AS sigla_uf,
    NULLIF(r.payload->>'idLegislatura', '')::INTEGER AS id_legislatura,
    NULLIF(LOWER(TRIM(r.payload->>'email')), '') AS email,
    NULLIF(TRIM(r.payload->>'urlFoto'), '') AS url_foto,
    NOW() AS updated_at
FROM bronze.raw_deputados r
ON CONFLICT (deputado_id) DO UPDATE SET
    nome = EXCLUDED.nome,
    sigla_partido = EXCLUDED.sigla_partido,
    sigla_uf = EXCLUDED.sigla_uf,
    id_legislatura = EXCLUDED.id_legislatura,
    email = EXCLUDED.email,
    url_foto = EXCLUDED.url_foto,
    updated_at = NOW();

INSERT INTO silver.fato_despesas (
    record_hash,
    deputado_id,
    ano,
    mes,
    cod_documento,
    tipo_despesa,
    cod_tipo_documento,
    tipo_documento,
    data_documento,
    num_documento,
    valor_documento,
    valor_glosa,
    valor_liquido,
    nome_fornecedor,
    cnpj_cpf_fornecedor,
    parcela,
    num_ressarcimento,
    url_documento,
    processed_at
)
SELECT
    r.record_hash,
    r.deputado_id,
    r.ano,
    r.mes,
    r.cod_documento,
    COALESCE(NULLIF(UPPER(TRIM(r.payload->>'tipoDespesa')), ''), 'NAO INFORMADO') AS tipo_despesa,
    NULLIF(r.payload->>'codTipoDocumento', '')::INTEGER AS cod_tipo_documento,
    NULLIF(TRIM(r.payload->>'tipoDocumento'), '') AS tipo_documento,
    CASE
        WHEN r.payload->>'dataDocumento' ~ '^\d{4}-\d{2}-\d{2}'
            THEN SUBSTRING(r.payload->>'dataDocumento' FROM 1 FOR 10)::DATE
        ELSE NULL
    END AS data_documento,
    NULLIF(TRIM(r.payload->>'numDocumento'), '') AS num_documento,
    ROUND(COALESCE(NULLIF(r.payload->>'valorDocumento', '')::NUMERIC, 0), 2) AS valor_documento,
    ROUND(COALESCE(NULLIF(r.payload->>'valorGlosa', '')::NUMERIC, 0), 2) AS valor_glosa,
    -- Regra de qualidade: a API às vezes devolve `valorLiquido` com sinal invertido
    -- (ex.: documento 750.00, glosa 0, líquido -750.00). Recalculamos pela fórmula da
    -- CEAP (líquido = documento - glosa), que preserva compensações legítimas
    -- (documento negativo). O valor original continua auditável no JSONB da Bronze.
    ROUND(
        COALESCE(NULLIF(r.payload->>'valorDocumento', '')::NUMERIC, 0)
        - COALESCE(NULLIF(r.payload->>'valorGlosa', '')::NUMERIC, 0),
        2
    ) AS valor_liquido,
    COALESCE(NULLIF(UPPER(TRIM(r.payload->>'nomeFornecedor')), ''), 'NAO INFORMADO') AS nome_fornecedor,
    NULLIF(REGEXP_REPLACE(COALESCE(r.payload->>'cnpjCpfFornecedor', ''), '[^0-9]', '', 'g'), '') AS cnpj_cpf_fornecedor,
    COALESCE(NULLIF(r.payload->>'parcela', '')::INTEGER, 0) AS parcela,
    NULLIF(TRIM(r.payload->>'numRessarcimento'), '') AS num_ressarcimento,
    NULLIF(TRIM(r.payload->>'urlDocumento'), '') AS url_documento,
    NOW() AS processed_at
FROM bronze.raw_despesas r
INNER JOIN silver.dim_deputados d
    ON d.deputado_id = r.deputado_id
WHERE r.ano = %(ano)s
  AND r.mes = %(mes)s
ON CONFLICT (record_hash) DO UPDATE SET
    tipo_despesa = EXCLUDED.tipo_despesa,
    cod_tipo_documento = EXCLUDED.cod_tipo_documento,
    tipo_documento = EXCLUDED.tipo_documento,
    data_documento = EXCLUDED.data_documento,
    num_documento = EXCLUDED.num_documento,
    valor_documento = EXCLUDED.valor_documento,
    valor_glosa = EXCLUDED.valor_glosa,
    valor_liquido = EXCLUDED.valor_liquido,
    nome_fornecedor = EXCLUDED.nome_fornecedor,
    cnpj_cpf_fornecedor = EXCLUDED.cnpj_cpf_fornecedor,
    parcela = EXCLUDED.parcela,
    num_ressarcimento = EXCLUDED.num_ressarcimento,
    url_documento = EXCLUDED.url_documento,
    processed_at = NOW();
