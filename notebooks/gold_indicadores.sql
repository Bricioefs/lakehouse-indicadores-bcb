-- Databricks notebook source
-- MAGIC %md
-- MAGIC # gold_indicadores · da Silver para as respostas
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Entra** | `indicadores_bcb.silver.observacoes` · as três séries |
-- MAGIC | **Sai** | `gold.indicadores_mensais` (1 linha por mês) e `gold.resumo_anual` (1 linha por ano) |
-- MAGIC | **Filtro** | linhas com `dq_valor_fora_da_faixa = true` não entram na conta (a Silver as guarda, a Gold decide não usar) |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é pequena e derivada, então é recalculada inteira a cada execução |
-- MAGIC
-- MAGIC **A pergunta:** *a Selic pagou acima da inflação (juro real positivo) e quanto o real se desvalorizou
-- MAGIC frente ao dólar, mês a mês e ano a ano?*
-- MAGIC
-- MAGIC Juro real não é Selic menos IPCA: é a divisão dos fatores, `(1 + selic) / (1 + ipca) − 1` (equação de Fisher).
-- MAGIC No ano, os meses se acumulam por produto, e não por soma: `exp(sum(ln(1 + taxa))) − 1`.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS indicadores_bcb;
CREATE SCHEMA  IF NOT EXISTS indicadores_bcb.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Mês a mês: Selic, IPCA, juro real e dólar
-- MAGIC O dólar é diário e as outras duas séries são mensais: o dólar é agregado ao mês **antes** do join, para
-- MAGIC que cada mês tenha uma linha de cada lado. A lista de meses vem das três séries, o que mantém o mês
-- MAGIC corrente, que já tem dólar mas ainda não tem IPCA publicado.

-- COMMAND ----------

CREATE OR REPLACE TABLE indicadores_bcb.gold.indicadores_mensais (
  mes                   DATE          COMMENT 'Primeiro dia do mês de referência',
  selic_mes_pct         DECIMAL(18,6) COMMENT 'Selic acumulada no mês, % (série SGS 4390)',
  ipca_mes_pct          DECIMAL(18,6) COMMENT 'IPCA do mês, % (série SGS 433). Nulo enquanto o IBGE não publica',
  juro_real_mes_pct     DOUBLE        COMMENT 'Juro real do mês, %: (1 + selic) / (1 + ipca) - 1. Negativo = a inflação venceu a Selic',
  dolar_abertura        DECIMAL(18,6) COMMENT 'PTAX venda do primeiro dia útil do mês, R$ (série SGS 1)',
  dolar_fechamento      DECIMAL(18,6) COMMENT 'PTAX venda do último dia útil do mês, R$',
  dolar_medio           DOUBLE        COMMENT 'Média da PTAX venda nos dias úteis do mês, R$',
  dolar_var_mes_pct     DOUBLE        COMMENT 'Variação do fechamento sobre o fechamento do mês anterior, %. Positivo = real perdeu valor',
  dias_cotacao          BIGINT        COMMENT 'Dias úteis com PTAX no mês'
)
COMMENT 'Selic, IPCA, juro real e dólar por mês. Origem: indicadores_bcb.silver.observacoes, sem as linhas marcadas como fora da faixa';

INSERT INTO indicadores_bcb.gold.indicadores_mensais
WITH base AS (
  SELECT * FROM indicadores_bcb.silver.observacoes WHERE NOT dq_valor_fora_da_faixa
),
dolar AS (
  SELECT CAST(date_trunc('MONTH', data) AS DATE) AS mes,
         min_by(valor, data)                     AS dolar_abertura,
         max_by(valor, data)                     AS dolar_fechamento,
         avg(valor)                              AS dolar_medio,
         count(*)                                AS dias_cotacao
  FROM base WHERE serie = '1'
  GROUP BY ALL
),
selic AS (SELECT data AS mes, valor AS selic_mes_pct FROM base WHERE serie = '4390'),
ipca  AS (SELECT data AS mes, valor AS ipca_mes_pct  FROM base WHERE serie = '433'),
meses AS (
  SELECT mes FROM dolar UNION SELECT mes FROM selic UNION SELECT mes FROM ipca
)
SELECT m.mes,
       s.selic_mes_pct,
       i.ipca_mes_pct,
       round(((1 + s.selic_mes_pct / 100) / (1 + i.ipca_mes_pct / 100) - 1) * 100, 4)  AS juro_real_mes_pct,
       d.dolar_abertura,
       d.dolar_fechamento,
       round(d.dolar_medio, 4)                                                          AS dolar_medio,
       round((d.dolar_fechamento / lag(d.dolar_fechamento) OVER (ORDER BY m.mes) - 1) * 100, 2) AS dolar_var_mes_pct,
       coalesce(d.dias_cotacao, 0)                                                      AS dias_cotacao
FROM meses AS m
LEFT JOIN dolar AS d ON d.mes = m.mes
LEFT JOIN selic AS s ON s.mes = m.mes
LEFT JOIN ipca  AS i ON i.mes = m.mes;

SELECT * FROM indicadores_bcb.gold.indicadores_mensais ORDER BY mes DESC LIMIT 24;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Ano a ano: quem venceu, a Selic ou a inflação?
-- MAGIC Taxas mensais acumuladas por produto. `ano_completo` avisa o ano em andamento: comparar um ano de 11 meses
-- MAGIC com anos de 12 é o erro que esta coluna evita.

-- COMMAND ----------

CREATE OR REPLACE TABLE indicadores_bcb.gold.resumo_anual (
  ano                        INT     COMMENT 'Ano de referência',
  ano_completo               BOOLEAN COMMENT 'true quando os 12 meses de Selic e de IPCA já foram publicados',
  meses_com_selic_e_ipca     BIGINT  COMMENT 'Meses do ano com as duas taxas publicadas',
  selic_acumulada_pct        DOUBLE  COMMENT 'Selic acumulada nos meses publicados, % (produto dos fatores mensais)',
  ipca_acumulado_pct         DOUBLE  COMMENT 'IPCA acumulado nos meses publicados, %',
  juro_real_acumulado_pct    DOUBLE  COMMENT '(1 + Selic acumulada) / (1 + IPCA acumulado) - 1, %',
  meses_juro_real_negativo   BIGINT  COMMENT 'Meses em que o IPCA superou a Selic',
  dolar_inicio               DECIMAL(18,6) COMMENT 'PTAX venda do primeiro dia útil do ano, R$',
  dolar_fim                  DECIMAL(18,6) COMMENT 'PTAX venda do último dia útil do ano (ou do último dia publicado), R$',
  dolar_var_ano_pct          DOUBLE  COMMENT 'Variação do dólar no ano, %. Positivo = real perdeu valor',
  dolar_minimo               DECIMAL(18,6) COMMENT 'Menor PTAX do ano, R$',
  dolar_maximo               DECIMAL(18,6) COMMENT 'Maior PTAX do ano, R$',
  dias_cotacao               BIGINT  COMMENT 'Dias úteis com PTAX no ano'
)
COMMENT 'Selic x IPCA (juro real) e dólar por ano. Origem: indicadores_bcb.silver.observacoes, sem as linhas marcadas como fora da faixa';

INSERT INTO indicadores_bcb.gold.resumo_anual
WITH base AS (
  SELECT * FROM indicadores_bcb.silver.observacoes WHERE NOT dq_valor_fora_da_faixa
),
taxas AS (
  SELECT year(s.data)                                                   AS ano,
         count(*)                                                       AS meses,
         (exp(sum(ln(1 + CAST(s.valor AS DOUBLE) / 100))) - 1) * 100    AS selic_acumulada_pct,
         (exp(sum(ln(1 + CAST(i.valor AS DOUBLE) / 100))) - 1) * 100    AS ipca_acumulado_pct,
         count_if(s.valor < i.valor)                                    AS meses_juro_real_negativo
  FROM base AS s
  JOIN base AS i ON i.serie = '433' AND i.data = s.data
  WHERE s.serie = '4390'
  GROUP BY ALL
),
dolar AS (
  SELECT year(data)          AS ano,
         min_by(valor, data) AS dolar_inicio,
         max_by(valor, data) AS dolar_fim,
         min(valor)          AS dolar_minimo,
         max(valor)          AS dolar_maximo,
         count(*)            AS dias_cotacao
  FROM base WHERE serie = '1'
  GROUP BY ALL
)
SELECT d.ano,
       coalesce(t.meses, 0) = 12                                                         AS ano_completo,
       coalesce(t.meses, 0)                                                              AS meses_com_selic_e_ipca,
       round(t.selic_acumulada_pct, 2)                                                   AS selic_acumulada_pct,
       round(t.ipca_acumulado_pct, 2)                                                    AS ipca_acumulado_pct,
       round(((1 + t.selic_acumulada_pct / 100) / (1 + t.ipca_acumulado_pct / 100) - 1) * 100, 2) AS juro_real_acumulado_pct,
       t.meses_juro_real_negativo,
       d.dolar_inicio,
       d.dolar_fim,
       round((d.dolar_fim / d.dolar_inicio - 1) * 100, 2)                                AS dolar_var_ano_pct,
       d.dolar_minimo,
       d.dolar_maximo,
       d.dias_cotacao
FROM dolar AS d
LEFT JOIN taxas AS t ON t.ano = d.ano;

SELECT * FROM indicadores_bcb.gold.resumo_anual ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Conferências: Gold x Silver
-- MAGIC Cada Gold tem que somar o mesmo que a Silver filtrada. Se um join perder ou duplicar linha, a soma denuncia.
-- MAGIC O `assert_true` faz o notebook (e o Job) falhar se alguma conferência não bater.

-- COMMAND ----------

CREATE OR REPLACE TEMPORARY VIEW conferencia_gold AS
WITH silver AS (
  SELECT count_if(serie = '1')    AS dolar_dias,
         count_if(serie = '4390') AS selic_meses,
         count_if(serie = '433')  AS ipca_meses
  FROM indicadores_bcb.silver.observacoes
  WHERE NOT dq_valor_fora_da_faixa
)
SELECT s.dolar_dias                                                                   AS silver_dias_dolar,
       (SELECT sum(dias_cotacao) FROM indicadores_bcb.gold.indicadores_mensais)       AS mensal_dias_dolar,
       (SELECT sum(dias_cotacao) FROM indicadores_bcb.gold.resumo_anual)              AS anual_dias_dolar,
       s.selic_meses                                                                  AS silver_meses_selic,
       (SELECT count(selic_mes_pct) FROM indicadores_bcb.gold.indicadores_mensais)    AS mensal_meses_selic,
       s.ipca_meses                                                                   AS silver_meses_ipca,
       (SELECT count(ipca_mes_pct) FROM indicadores_bcb.gold.indicadores_mensais)     AS mensal_meses_ipca,
       (SELECT sum(meses_com_selic_e_ipca) FROM indicadores_bcb.gold.resumo_anual)    AS anual_meses_selic_e_ipca,
       (SELECT count(*)
          FROM indicadores_bcb.silver.observacoes AS sl
          JOIN indicadores_bcb.silver.observacoes AS ip
            ON ip.serie = '433' AND ip.data = sl.data AND NOT ip.dq_valor_fora_da_faixa
         WHERE sl.serie = '4390' AND NOT sl.dq_valor_fora_da_faixa)                    AS silver_meses_com_as_duas
FROM silver AS s;

SELECT * FROM conferencia_gold;

-- COMMAND ----------

SELECT assert_true(silver_dias_dolar = mensal_dias_dolar AND silver_dias_dolar = anual_dias_dolar,
                   'Gold: dias de dólar não batem com a Silver')                  AS dolar_confere,
       assert_true(silver_meses_selic = mensal_meses_selic,
                   'Gold mensal: meses de Selic não batem com a Silver')          AS selic_confere,
       assert_true(silver_meses_ipca = mensal_meses_ipca,
                   'Gold mensal: meses de IPCA não batem com a Silver')           AS ipca_confere,
       assert_true(anual_meses_selic_e_ipca = silver_meses_com_as_duas,
                   'Gold anual: meses com Selic e IPCA não batem com a Silver')   AS anual_confere
FROM conferencia_gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · A resposta, em uma consulta

-- COMMAND ----------

SELECT ano,
       ano_completo,
       selic_acumulada_pct,
       ipca_acumulado_pct,
       juro_real_acumulado_pct,
       CASE WHEN juro_real_acumulado_pct >= 0 THEN 'Selic venceu' ELSE 'inflação venceu' END AS quem_venceu,
       dolar_var_ano_pct
FROM indicadores_bcb.gold.resumo_anual
ORDER BY ano;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · Acesso
-- MAGIC A Gold é a camada de consumo: leitura para todos os usuários da conta.

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG indicadores_bcb TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA indicadores_bcb.gold TO `account users`;
