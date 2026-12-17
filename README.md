# Pipeline Medalhão — Dados Abertos da Câmara dos Deputados (Apache Airflow + PostgreSQL)

Pipeline de Engenharia de Dados em **Arquitetura Medalhão (`Bronze → Silver → Gold`)** orquestrado pelo **Apache Airflow**, utilizando dados reais da **API de Dados Abertos da Câmara dos Deputados (CEAP — Cota para o Exercício da Atividade Parlamentar)**, persistência em **PostgreSQL**, encadeamento reativo via **Triggers (`Airflow Datasets` + `Deferrable HttpSensor`)** e **alertas automatizados no Telegram**.

---

## 1. Problema e Contexto

A Câmara dos Deputados disponibiliza publicamente os gastos da Cota Parlamentar (CEAP) via API REST. Apesar de abertos, esses dados chegam em formato semiestruturado, paginados por parlamentar, sujeitos a glosas, parcelas, duplicidades de documentos sem número fiscal e indisponibilidades temporárias de API.

Este projeto resolve o ciclo completo de ingestão, saneamento e agregação analítica desses dados públicos para responder perguntas como:
- Quais partidos e UFs concentram os maiores gastos parlamentares no período?
- Quais categorias de despesa (combustível, divulgação, passagens aéreas, consultorias) representam maior parcela do orçamento?
- Quais parlamentares e fornecedores lideram o volume de desembolso líquido?

---

## 2. Arquitetura da Solução

```mermaid
flowchart LR
    API["API Câmara dos Deputados\n(/api/v2/deputados e /despesas)"]
    TRIG["Gatilhos de Entrada\nREST API / Manual / Cron Fallback\n+ HttpSensor (Deferrable)"]

    subgraph DW["PostgreSQL Data Warehouse (postgres-dw)"]
        B["Camada BRONZE\nbronze.raw_deputados\nbronze.raw_despesas (JSONB)"]
        S["Camada SILVER\nsilver.dim_deputados\nsilver.fato_despesas"]
        G["Camada GOLD\ngold.agg_gastos_partido_uf\ngold.agg_gastos_tipo_despesa\ngold.agg_top_deputados_fornecedores"]
        A["Auditoria\naudit.pipeline_runs"]
    end

    subgraph AF["Apache Airflow (LocalExecutor + Triggerer)"]
        D1["DAG 01: bronze_camara_ingest"]
        D2["DAG 02: silver_camara_transform"]
        D3["DAG 03: gold_camara_marts"]
    end

    TG["Telegram Bot\nAlertas de Falha + Resumo Gold"]

    TRIG --> D1
    API --> D1
    D1 -->|Upsert JSONB| B
    D1 -->|Dataset: camara_bronze| D2
    B --> D2
    D2 -->|Limpeza + Deduplicação| S
    D2 -->|Dataset: camara_silver| D3
    S --> D3
    D3 -->|Marts Analíticos| G
    D1 & D2 & D3 -.->|Métricas| A
    D1 & D2 & D3 -.->|on_failure_callback| TG
    D3 -->|Resumo Executivo| TG
```

### Fluxo das Camadas
1. **Bronze (`01_bronze_camara`):**
   - Valida disponibilidade da API com `HttpSensor` **deferrable** (executado no `airflow-triggerer` sem ocupar slot de worker).
   - Extrai deputados e suas despesas paginadas para o período configurado (`ano`, `mes`, `max_deputados`).
   - Armazena o payload JSON bruto em `JSONB` no PostgreSQL com `record_hash` determinístico e `UPSERT` idempotente.
   - Publica atualização no `Dataset` da Bronze.
2. **Silver (`02_silver_camara`):**
   - Disparada automaticamente via **Data-Aware Trigger** quando a Bronze conclui.
   - Aplica tipagem estrita (`NUMERIC(12,2)`, `DATE`), normalização de textos/CNPJ/CPF, tratamento de valores nulos/glosas e deduplicação por `record_hash`.
   - Recalcula `valor_liquido = valor_documento - valor_glosa` (fórmula da CEAP), corrigindo registros que a API devolve com sinal invertido.
   - Atualiza `silver.dim_deputados` e `silver.fato_despesas` de forma idempotente e publica no `Dataset` da Silver.
3. **Gold (`03_gold_camara`):**
   - Disparada automaticamente via **Data-Aware Trigger** quando a Silver conclui.
   - Consolida tabelas analíticas prontas para BI/SQL (`agg_gastos_partido_uf`, `agg_gastos_tipo_despesa`, `agg_top_deputados_fornecedores`) usando substituição transacional por competência (`ano`, `mes`).
   - Envia **resumo executivo no Telegram** com contagens das três camadas, valor total auditado e destaques do período.

---

## 3. Ferramentas Utilizadas e Justificativas

| Ferramenta | Papel no Projeto | Justificativa da Escolha |
| :--- | :--- | :--- |
| **Apache Airflow 2.10** | Orquestração, Triggers, Retries e Observabilidade | Padrão de mercado para pipelines em camadas, oferecendo UI completa, `Airflow Datasets` para encadeamento desacoplado e `Triggerer` para sensores assíncronos. |
| **PostgreSQL 16 (DW)** | Banco Relacional Medalhão (`bronze`, `silver`, `gold`, `audit`) | Suporta `JSONB` nativo para a camada Bronze, `ON CONFLICT` para idempotência transacional e SQL analítico robusto para Silver/Gold, isolado do banco de metadados do Airflow. |
| **Docker & Docker Compose** | Empacotamento e reprodutibilidade | Garante subida completa com um único comando (`docker compose up`), separando `postgres-airflow`, `postgres-dw`, `webserver`, `scheduler` e `triggerer`. |
| **API Dados Abertos Câmara** | Fonte de dados governamental real | API pública oficial, sem necessidade de chave de acesso, com paginação e riqueza relacional real (parlamentares, partidos, UFs, fornecedores e despesas). |
| **Telegram Bot API** | Notificações de ciclo de vida | Canal leve e instantâneo para alertar falhas em qualquer task e entregar o resumo da execução após a camada Gold. |

---

## 4. Decisões Técnicas Relevantes

1. **Encadeamento via `Airflow Datasets` em vez de `TriggerDagRunOperator`:**
   - Em vez de acoplar explicitamente `dag_01` chamando `dag_02`, cada DAG declara o que produz (`outlets=[...]`) e o que consome (`schedule=[...]`). Isso desacopla as camadas Medalhão: novas DAGs consumidoras podem ser plugadas na Bronze ou Silver sem editar a DAG produtora.
2. **`HttpSensor` com `deferrable=True` no `airflow-triggerer`:**
   - Demonstra o uso real de triggers assíncronos no Airflow: enquanto aguarda a API governamental responder `200 OK`, o sensor libera o worker e fica suspenso no `triggerer`.
3. **Estratégia de Idempotência por Hash Determinístico (`SHA-256`) + `UPSERT`:**
   - Na API da Câmara, registros sem nota fiscal podem vir com `codDocumento = 0` ou divididos em parcelas. Por isso, em vez de confiar apenas em `codDocumento`, calculamos um `record_hash` determinístico sobre a chave natural composta (`deputado_id`, `ano`, `mes`, `codDocumento`, `numDocumento`, `tipoDespesa`, `dataDocumento`, `valorDocumento`, `valorLiquido`, `cnpjCpfFornecedor`, `parcela`). Re-executar o mesmo período atualiza sem duplicar.
   - Na camada Gold, o recálculo do período `(ano, mes)` roda dentro de uma única transação (`DELETE` da competência + `INSERT`), garantindo consistência mesmo após reprocessamentos.
4. **Separação entre `postgres-airflow` e `postgres-dw`:**
   - Os metadados operacionais do Airflow nunca se misturam com os dados de negócio do Data Warehouse.
5. **Parametrização de volume (`max_deputados`):**
   - A Câmara possui 513 deputados em exercício. O pipeline suporta extração completa (`max_deputados=0`) ou limitada (padrão `25` no `.env` / `dag_run.conf`) para permitir validações e demonstrações rápidas sem sobrecarga da API pública.
6. **Degradação segura do Telegram:**
   - Se `TELEGRAM_BOT_TOKEN` ou `TELEGRAM_CHAT_ID` não estiverem configurados no `.env`, os callbacks registram um `WARNING` nos logs do Airflow e não interrompem o pipeline.
7. **Valor líquido recalculado na Silver:**
   - Na amostra validada, cerca de 78% das despesas chegam da API com `valorLiquido = -valorDocumento` mesmo sem glosa, o que deixaria os marts Gold negativos. A Silver aplica a fórmula da CEAP (`documento - glosa`), que reconcilia 100% dos registros e preserva compensações legítimas (documento negativo). O valor original fica preservado no `JSONB` da Bronze para auditoria.

---

## Pitch em Vídeo

- **Link:** [INSERIR LINK DO VÍDEO AQUI](#) *(YouTube não listado / Google Drive com acesso "qualquer pessoa com o link")*
- **Duração:** 5–10 minutos — problema, arquitetura, demonstração do pipeline rodando e decisões técnicas.
- **Slides:** [INSERIR LINK DOS SLIDES AQUI](#)

---

## 5. Instruções de Execução (Do Zero)

### Pré-requisitos
- **Docker** e **Docker Compose** instalados
- **Git**

### Passo 1 — Clonar o repositório e configurar variáveis de ambiente
```bash
git clone https://github.com/op1ter/DadosGov-Orq.git
cd DadosGov-Orq
cp .env.example .env
```

*(Opcional, mas recomendado para alertas)* Edite o arquivo `.env` e preencha:
```env
TELEGRAM_BOT_TOKEN=seu_token_aqui
TELEGRAM_CHAT_ID=seu_chat_id_aqui
```

### Passo 2 — Subir toda a stack com Docker
```bash
docker compose up -d --build
```

Aguarde a inicialização do `airflow-init` e verifique os containers:
```bash
docker compose ps
```

### Passo 3 — Acessar a UI do Airflow e disparar o pipeline
1. Acesse **[http://localhost:8080](http://localhost:8080)**
   - Usuário: `airflow` (ou o definido em `.env`)
   - Senha: `airflow` (ou a definida em `.env`)
2. Ative (unpause) as três DAGs:
   - `01_bronze_camara_ingest`
   - `02_silver_camara_transform`
   - `03_gold_camara_marts`
3. Dispare a `01_bronze_camara_ingest` clicando em **Trigger DAG w/ config** com parâmetros opcionais:
   ```json
   {
     "ano": 2025,
     "mes": 1,
     "max_deputados": 25
   }
   ```
   Ou via script/API REST:
   ```bash
   python scripts/trigger_pipeline.py --ano 2025 --mes 1 --max-deputados 25
   ```
4. Acompanhe o encadeamento automático:
   - Ao concluir a `01_bronze_camara_ingest`, a `02_silver_camara_transform` será disparada pelo Dataset Bronze.
   - Ao concluir a `02_silver_camara_transform`, a `03_gold_camara_marts` será disparada pelo Dataset Silver e enviará o resumo no Telegram.

### Passo 4 — Consultar os resultados no PostgreSQL DW
```bash
docker compose exec postgres-dw psql -U dw_user -d medallion_dw
```

Exemplos de consulta nas camadas:
```sql
-- Contagem por camada
SELECT 'bronze_deputados' AS tabela, COUNT(*) FROM bronze.raw_deputados
UNION ALL
SELECT 'bronze_despesas', COUNT(*) FROM bronze.raw_despesas
UNION ALL
SELECT 'silver_deputados', COUNT(*) FROM silver.dim_deputados
UNION ALL
SELECT 'silver_despesas', COUNT(*) FROM silver.fato_despesas
UNION ALL
SELECT 'gold_partido_uf', COUNT(*) FROM gold.agg_gastos_partido_uf;

-- Top 10 gastos por partido/UF (Gold)
SELECT ano, mes, sigla_partido, sigla_uf, qtd_deputados, qtd_despesas, total_valor_liquido
FROM gold.agg_gastos_partido_uf
ORDER BY total_valor_liquido DESC
LIMIT 10;

-- Auditoria de execuções
SELECT dag_id, layer, status, records_processed, started_at, finished_at
FROM audit.pipeline_runs
ORDER BY id DESC
LIMIT 10;
```

### Passo 5 — Executar testes automatizados
```bash
docker compose exec airflow-webserver pytest /opt/airflow/tests -v
```

### Passo 6 — Encerrar os serviços
```bash
docker compose down        # preserva volumes
docker compose down -v     # limpa bancos e volumes do zero
```

---

## 6. Estrutura do Repositório

```text
.
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── README.md
├── init-db/
│   └── 01_init_medallion.sql
├── dags/
│   ├── common/
│   │   ├── __init__.py
│   │   ├── camara_client.py
│   │   ├── config.py
│   │   ├── db.py
│   │   └── telegram.py
│   ├── dag_01_bronze_camara.py
│   ├── dag_02_silver_camara.py
│   └── dag_03_gold_camara.py
├── sql/
│   ├── silver_transform.sql
│   └── gold_marts.sql
├── scripts/
│   └── trigger_pipeline.py
└── tests/
    ├── test_camara_client.py
    └── test_dags_integrity.py
```
