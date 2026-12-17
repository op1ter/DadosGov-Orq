CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS audit;

-- ==========================================
-- CAMADA BRONZE: Dados brutos em JSONB
-- ==========================================
CREATE TABLE IF NOT EXISTS bronze.raw_deputados (
    deputado_id INTEGER PRIMARY KEY,
    payload JSONB NOT NULL,
    payload_hash VARCHAR(64) NOT NULL,
    source_url TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS bronze.raw_despesas (
    record_hash VARCHAR(64) PRIMARY KEY,
    deputado_id INTEGER NOT NULL,
    ano INTEGER NOT NULL,
    mes INTEGER NOT NULL,
    cod_documento BIGINT,
    payload JSONB NOT NULL,
    source_url TEXT NOT NULL,
    run_id TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_despesas_periodo_dep
    ON bronze.raw_despesas (ano, mes, deputado_id);

-- ==========================================
-- CAMADA SILVER: Dados limpos, tipados e deduplicados
-- ==========================================
CREATE TABLE IF NOT EXISTS silver.dim_deputados (
    deputado_id INTEGER PRIMARY KEY,
    nome TEXT NOT NULL,
    sigla_partido VARCHAR(32) NOT NULL DEFAULT 'SEM PARTIDO',
    sigla_uf VARCHAR(4) NOT NULL DEFAULT 'ND',
    id_legislatura INTEGER,
    email TEXT,
    url_foto TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.fato_despesas (
    record_hash VARCHAR(64) PRIMARY KEY,
    deputado_id INTEGER NOT NULL REFERENCES silver.dim_deputados(deputado_id),
    ano INTEGER NOT NULL,
    mes INTEGER NOT NULL,
    cod_documento BIGINT,
    tipo_despesa TEXT NOT NULL,
    cod_tipo_documento INTEGER,
    tipo_documento TEXT,
    data_documento DATE,
    num_documento TEXT,
    valor_documento NUMERIC(12, 2) NOT NULL,
    valor_glosa NUMERIC(12, 2) NOT NULL DEFAULT 0.00,
    valor_liquido NUMERIC(12, 2) NOT NULL,
    nome_fornecedor TEXT NOT NULL,
    cnpj_cpf_fornecedor VARCHAR(20),
    parcela INTEGER NOT NULL DEFAULT 0,
    num_ressarcimento TEXT,
    url_documento TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fato_despesas_periodo
    ON silver.fato_despesas (ano, mes);

CREATE INDEX IF NOT EXISTS idx_fato_despesas_deputado
    ON silver.fato_despesas (deputado_id);

-- ==========================================
-- CAMADA GOLD: Marts analíticos agregados
-- ==========================================
CREATE TABLE IF NOT EXISTS gold.agg_gastos_partido_uf (
    ano INTEGER NOT NULL,
    mes INTEGER NOT NULL,
    sigla_partido VARCHAR(32) NOT NULL,
    sigla_uf VARCHAR(4) NOT NULL,
    qtd_deputados INTEGER NOT NULL,
    qtd_despesas INTEGER NOT NULL,
    total_valor_documento NUMERIC(14, 2) NOT NULL,
    total_valor_glosa NUMERIC(14, 2) NOT NULL,
    total_valor_liquido NUMERIC(14, 2) NOT NULL,
    ticket_medio NUMERIC(14, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ano, mes, sigla_partido, sigla_uf)
);

CREATE TABLE IF NOT EXISTS gold.agg_gastos_tipo_despesa (
    ano INTEGER NOT NULL,
    mes INTEGER NOT NULL,
    tipo_despesa TEXT NOT NULL,
    qtd_despesas INTEGER NOT NULL,
    total_valor_liquido NUMERIC(14, 2) NOT NULL,
    percentual_total NUMERIC(6, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ano, mes, tipo_despesa)
);

CREATE TABLE IF NOT EXISTS gold.agg_top_deputados_fornecedores (
    ano INTEGER NOT NULL,
    mes INTEGER NOT NULL,
    deputado_id INTEGER NOT NULL,
    nome_deputado TEXT NOT NULL,
    sigla_partido VARCHAR(32) NOT NULL,
    sigla_uf VARCHAR(4) NOT NULL,
    qtd_despesas INTEGER NOT NULL,
    qtd_fornecedores_distintos INTEGER NOT NULL,
    total_valor_liquido NUMERIC(14, 2) NOT NULL,
    top_fornecedor TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ano, mes, deputado_id)
);

-- ==========================================
-- AUDITORIA: Controle e rastreabilidade de execuções
-- ==========================================
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    id SERIAL PRIMARY KEY,
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    layer VARCHAR(16) NOT NULL,
    ano INTEGER,
    mes INTEGER,
    status VARCHAR(16) NOT NULL,
    records_processed INTEGER NOT NULL DEFAULT 0,
    details JSONB,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
