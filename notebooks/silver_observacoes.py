# Databricks notebook source
# MAGIC %md
# MAGIC # silver_observacoes · da Bronze para a Silver, todas as séries no mesmo contrato
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `serie` (código SGS) |
# MAGIC | **Entra** | `indicadores_bcb.bronze.sgs_<serie>_raw` · 1 linha = 1 valor de uma extração |
# MAGIC | **Sai** | `indicadores_bcb.silver.observacoes` · 1 linha = 1 valor de uma série numa data, na extração mais nova |
# MAGIC | **Chave** | `(serie, data)` |
# MAGIC | **Versão** | `_extraido_em`, o carimbo da extração (o SGS não publica data de revisão) |
# MAGIC | **Regra** | rodar de novo não insere nem atualiza nada: o 2º `MERGE` mexe em **0 linhas** |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Grão.** Uma linha por série e data.
# MAGIC 2. **Tipo.** `data` em texto `dd/MM/aaaa` vira `DATE`; `valor` em texto vira `DECIMAL(18,6)`.
# MAGIC 3. **Escopo.** Tudo o que a API publicou fica, com marcas de qualidade quando é suspeito. Só sai o que não
# MAGIC    tem como ser usado (valor que não é número, data no futuro), e a contagem fica escrita.
# MAGIC 4. **Versão.** `MERGE` por `(serie, data)`: valor novo entra; valor **revisto** numa extração mais nova
# MAGIC    atualiza; a mesma informação relida não toca em nada.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC Schema explícito, com `COMMENT` em cada coluna. A `PRIMARY KEY` no Unity Catalog é informativa: quem
# MAGIC impede duplicata é o `MERGE`. O Change Data Feed guarda o antes e o depois de cada revisão.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS indicadores_bcb;
# MAGIC CREATE SCHEMA  IF NOT EXISTS indicadores_bcb.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS indicadores_bcb.silver.observacoes (
# MAGIC   serie                   STRING        NOT NULL COMMENT 'Código da série no SGS do Banco Central: 1 (dólar PTAX venda), 433 (IPCA mensal), 4390 (Selic acumulada no mês)',
# MAGIC   data                    DATE          NOT NULL COMMENT 'Data de referência do valor. Séries mensais usam o dia 1 do mês',
# MAGIC   valor                   DECIMAL(18,6)          COMMENT 'Valor publicado pelo Banco Central, na unidade da coluna unidade',
# MAGIC   serie_nome              STRING                 COMMENT 'Nome da série, do contrato em series.py',
# MAGIC   unidade                 STRING                 COMMENT 'R$ por US$ ou % a.m.',
# MAGIC   periodicidade           STRING                 COMMENT 'diaria ou mensal',
# MAGIC   dq_valor_fora_da_faixa  BOOLEAN                COMMENT 'Regra de qualidade 4: valor fora da faixa plausível da série (fica na Silver, marcado)',
# MAGIC   dq_fim_de_semana        BOOLEAN                COMMENT 'Regra de qualidade 5: série diária com data em sábado ou domingo (fica na Silver, marcado)',
# MAGIC   _extraido_em            TIMESTAMP              COMMENT 'Quando a API foi chamada (UTC). É a versão: decide o MERGE',
# MAGIC   _arquivo_origem         STRING                 COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _atualizado_na_silver   TIMESTAMP              COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT observacoes_pk PRIMARY KEY (serie, data)
# MAGIC )
# MAGIC COMMENT 'Um valor por série do SGS e por data, na extração mais nova. Séries: dólar PTAX (diária), IPCA e Selic do mês (mensais)'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS indicadores_bcb.silver.dq_resultados (
# MAGIC   executado_em  TIMESTAMP COMMENT 'Quando a regra foi avaliada',
# MAGIC   serie         STRING    COMMENT 'Código da série',
# MAGIC   regra         STRING    COMMENT 'Identificador da regra de qualidade',
# MAGIC   descricao     STRING    COMMENT 'O que a regra verifica',
# MAGIC   violacoes     BIGINT    COMMENT 'Quantas linhas violaram a regra nesta execução',
# MAGIC   acao          STRING    COMMENT 'O que o notebook faz com as linhas que violam'
# MAGIC )
# MAGIC COMMENT 'Histórico das regras de data quality da Silver: uma linha por regra, série e execução';

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from series import CATALOGO, SERIES

dbutils.widgets.dropdown("serie", "1", list(SERIES))
SERIE  = dbutils.widgets.get("serie")
cfg    = SERIES[SERIE]
BRONZE = f"{CATALOGO}.bronze.sgs_{SERIE}_raw"
SILVER = f"{CATALOGO}.silver.observacoes"
DQ     = f"{CATALOGO}.silver.dq_resultados"
COLUNAS = spark.table(SILVER).columns          # o contrato, lido da própria tabela

print(f"serie={SERIE} ({cfg['nome']})  {BRONZE} -> {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Tipo: texto da API para o contrato
# MAGIC | Bronze | Silver | Decisão |
# MAGIC |---|---|---|
# MAGIC | `data` = `"04/01/2016"` | `DATE` | formato `dd/MM/yyyy`; `try_to_timestamp` devolve nulo em vez de quebrar, e a regra 1 decide |
# MAGIC | `valor` = `"4.0387"` | `DECIMAL(18,6)` | o SGS usa ponto decimal; a Selic diária tem 6 casas. `try_cast`: texto que não é número vira nulo, e a regra 2 decide |
# MAGIC | nome do arquivo `extracao=20261209T101500Z.json` | `_extraido_em TIMESTAMP` | é a versão da linha |

# COMMAND ----------

bronze = spark.table(BRONZE)

tipado = bronze.select(
    F.lit(SERIE).alias("serie"),
    F.expr("CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE)").alias("data"),
    F.expr("try_cast(valor AS DECIMAL(18,6))").alias("valor"),
    F.col("valor").alias("_valor_texto"),
    F.lit(cfg["nome"]).alias("serie_nome"),
    F.lit(cfg["unidade"]).alias("unidade"),
    F.lit(cfg["periodicidade"]).alias("periodicidade"),
    F.expr(r"try_to_timestamp(regexp_extract(_source_file, 'extracao=([0-9]{8}T[0-9]{6})Z', 1), 'yyyyMMdd\'T\'HHmmss')")
     .alias("_extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
)

print(f"Bronze: {bronze.count()} linhas, de {bronze.select('_source_file').distinct().count()} arquivo(s)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Data quality: cinco regras, escritas a partir do dado
# MAGIC Antes de escrever as regras, a API foi consultada de 2016 a 2025: nenhuma data repetida por extração,
# MAGIC dólar entre 3,05 e 6,21, IPCA entre −0,68 e 1,62 (deflação existe: valor negativo é dado bom), Selic do mês
# MAGIC entre 0,13 e 1,28. As faixas ficaram largas de propósito (`series.py`): pegam erro de escala, e não
# MAGIC um mês atípico.
# MAGIC
# MAGIC | # | Regra | Ação |
# MAGIC |---|---|---|
# MAGIC | 1 | Chave completa: `data` converte para `DATE` e não se repete dentro da mesma extração | **Job falha**: chave quebrada é defeito da extração, e não do dado |
# MAGIC | 2 | `valor` é número | **sai da Silver**: sem número não há o que somar |
# MAGIC | 3 | `data` não está no futuro | **sai da Silver**: valor para data que ainda não chegou é erro |
# MAGIC | 4 | `valor` dentro da faixa plausível da série | **fica, marcado** em `dq_valor_fora_da_faixa`: a Gold decide se usa |
# MAGIC | 5 | série diária não tem data em fim de semana (PTAX só em dia útil) | **fica, marcado** em `dq_fim_de_semana` |

# COMMAND ----------

minimo, maximo = cfg["faixa"]

r1_nula     = tipado.where("data IS NULL").count()
r1_repetida = (tipado.where("data IS NOT NULL")
                     .groupBy("_arquivo_origem", "data").count().where("count > 1").count())
r2 = tipado.where("data IS NOT NULL AND valor IS NULL").count()
r3 = tipado.where("data > current_date()").count()
marcado = (tipado
           .withColumn("dq_valor_fora_da_faixa",
                       (F.col("valor") < F.lit(minimo)) | (F.col("valor") > F.lit(maximo)))
           .withColumn("dq_fim_de_semana",
                       F.lit(cfg["periodicidade"] == "diaria") & F.dayofweek("data").isin(1, 7)))
r4 = marcado.where("dq_valor_fora_da_faixa").count()
r5 = marcado.where("dq_fim_de_semana").count()

regras = [
    ("1_chave_completa", "data converte para DATE e não se repete na mesma extração", r1_nula + r1_repetida,
     "Job falha"),
    ("2_valor_numerico", "valor é um número", r2, "sai da Silver"),
    ("3_data_nao_futura", "data não está no futuro", r3, "sai da Silver"),
    ("4_valor_na_faixa", f"valor entre {minimo} e {maximo} ({cfg['unidade']})", r4, "fica, marcado"),
    ("5_dia_util", "série diária sem sábado ou domingo", r5, "fica, marcado"),
]
dq = (spark.createDataFrame([(SERIE, *r) for r in regras],
                            "serie string, regra string, descricao string, violacoes bigint, acao string")
           .withColumn("executado_em", F.current_timestamp())
           .select("executado_em", "serie", "regra", "descricao", "violacoes", "acao"))
dq.write.mode("append").saveAsTable(DQ)
display(dq)

if r1_nula or r1_repetida:
    display(tipado.where("data IS NULL"))
    raise Exception(f"Regra 1 violada: {r1_nula} data(s) inválida(s), {r1_repetida} data(s) repetida(s) na mesma extração")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Escopo e versão: uma linha por `(serie, data)`
# MAGIC Saem só as linhas das regras 2 e 3. Depois, a janela fica com a extração mais nova de cada data: a Bronze
# MAGIC acumula uma linha por extração, e o `MERGE` exige no máximo uma linha da origem por chave.

# COMMAND ----------

validas = marcado.where("valor IS NOT NULL AND data <= current_date()")

mais_nova = Window.partitionBy("serie", "data").orderBy(F.col("_extraido_em").desc(), F.col("_arquivo_origem").desc())
origem = (validas
          .withColumn("_ordem", F.row_number().over(mais_nova))
          .where("_ordem = 1")
          .withColumn("_atualizado_na_silver", F.current_timestamp())
          .select(*COLUNAS))                    # mesmos nomes e ordem da tabela, ou erro aqui

n_bronze, n_validas, n_origem = bronze.count(), validas.count(), origem.count()
print(f"Bronze:                       {n_bronze:>6} linhas")
print(f"saem pelas regras 2 e 3:      {n_bronze - n_validas:>6} linhas")
print(f"versões antigas descartadas:  {n_validas - n_origem:>6} linhas")
print(f"origem do MERGE:              {n_origem:>6} linhas, uma por (serie, data)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · MERGE
# MAGIC | A origem traz | A Silver tem | Resultado |
# MAGIC |---|---|---|
# MAGIC | `(serie, data)` novo | nada | **INSERT** |
# MAGIC | `(serie, data)` de extração mais nova **com valor diferente** | a versão anterior | **UPDATE** (revisão do BC) |
# MAGIC | `(serie, data)` com o mesmo valor | a mesma informação | **nada** |
# MAGIC
# MAGIC Sem a condição no `WHEN MATCHED`, cada execução reescreveria a tabela inteira; e um arquivo velho relido
# MAGIC apagaria uma revisão nova.

# COMMAND ----------

def merge_observacoes(df):
    df.createOrReplaceTempView("origem")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.serie = '{SERIE}' AND t.serie = s.serie AND t.data = s.data
        WHEN MATCHED AND s._extraido_em > t._extraido_em AND s.valor <> t.valor THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

display(merge_observacoes(origem))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Idempotência: o segundo MERGE
# MAGIC O mesmo `MERGE`, com a mesma origem, logo em seguida. Esperado: `num_affected_rows = 0`.

# COMMAND ----------

segundo = merge_observacoes(origem).first()
print(f"2º MERGE: {segundo.num_affected_rows} linhas mexidas "
      f"(inseridas {segundo.num_inserted_rows}, atualizadas {segundo.num_updated_rows})")
if segundo.num_affected_rows != 0:
    raise Exception("O 2º MERGE mexeu em linhas: a Silver não é idempotente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências: Silver x Bronze

# COMMAND ----------

conferencia = spark.sql(f"""
    SELECT '{SERIE}'                                                   AS serie,
           {n_bronze}                                                  AS linhas_na_bronze,
           (SELECT count(DISTINCT data) FROM {BRONZE}
             WHERE CAST(try_to_timestamp(data, 'dd/MM/yyyy') AS DATE) IS NOT NULL) AS datas_distintas_na_bronze,
           {n_bronze - n_validas}                                      AS removidas_pelas_regras,
           count(*)                                                    AS linhas_na_silver,
           count(DISTINCT data)                                        AS datas_distintas_na_silver,
           count_if(dq_valor_fora_da_faixa)                            AS marcadas_fora_da_faixa,
           count_if(dq_fim_de_semana)                                  AS marcadas_fim_de_semana,
           min(data)                                                   AS primeira_data,
           max(data)                                                   AS ultima_data
    FROM {SILVER}
    WHERE serie = '{SERIE}'
""")
display(conferencia)

c = conferencia.first()
if c.linhas_na_silver != c.datas_distintas_na_silver or c.linhas_na_silver != n_origem:
    raise Exception(f"Silver não confere com a Bronze: {c.asDict()}")
print(f"Silver confere: {c.linhas_na_silver} datas distintas, uma linha cada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Acesso
# MAGIC A Silver é lida por quem constrói a Gold e pelos analistas: leitura para todos os usuários da conta,
# MAGIC escrita só para o dono (o Job). Se o workspace não permitir o `GRANT`, o aviso aparece e o pipeline segue.

# COMMAND ----------

for comando in [f"GRANT USE CATALOG ON CATALOG {CATALOGO} TO `account users`",
                f"GRANT USE SCHEMA ON SCHEMA {CATALOGO}.silver TO `account users`",
                f"GRANT SELECT ON TABLE {SILVER} TO `account users`"]:
    try:
        spark.sql(comando)
        print("ok  ", comando)
    except Exception as erro:
        print("aviso", comando, "->", str(erro).splitlines()[0])

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas"))
        .limit(10))
