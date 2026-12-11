# Databricks notebook source
# MAGIC %md
# MAGIC # bronze_ingestao · séries do Banco Central, da API até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `serie` (código SGS: `1`, `433`, `4390`) · `ano_inicio` · `ano_fim` · `extrair` (`sim` ou `nao`) |
# MAGIC | **Entra** | API SGS do Banco Central: `api.bcb.gov.br/dados/serie/bcdata.sgs.<serie>/dados` |
# MAGIC | **Sai** | `landing/sgs/<serie>/ano=AAAA/extracao=<UTC>.json` e `indicadores_bcb.bronze.sgs_<serie>_raw` |
# MAGIC | **Memória** | `checkpoints/sgs/<serie>`: um checkpoint por série |
# MAGIC | **Regra** | rodar de novo sem novidade na API não cria arquivo nem linha nova |
# MAGIC
# MAGIC As decisões deste notebook:
# MAGIC 1. **Um notebook só para todas as séries.** A fatia natural da API é o código da série: ele vira o widget
# MAGIC    `serie`, e a landing, o checkpoint e a tabela saem dele. Ninguém escolhe caminho à mão.
# MAGIC 2. **Fatia por ano.** O SGS aceita no máximo 10 anos por pedido em série diária (acima disso responde `406`).
# MAGIC    Um pedido por ano fica longe do limite e deixa o caminho do arquivo determinístico.
# MAGIC 3. **Landing guarda o histórico.** Cada extração que traz conteúdo novo vira um arquivo novo
# MAGIC    (`extracao=<timestamp UTC>.json`). Se o conteúdo é idêntico ao último arquivo da mesma fatia (mesmo hash),
# MAGIC    nada é gravado. Assim uma revisão do Banco Central chega à Bronze sem apagar o que a API disse antes.
# MAGIC 4. **Conferido contra a API antes de gravar.** O SGS não tem endpoint de contagem: a conferência é sobre o
# MAGIC    que veio (datas dentro da janela, sem data repetida, meses completos nos anos fechados) e sobre o que
# MAGIC    foi gravado (o arquivo relido tem o mesmo número de registros da resposta).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS indicadores_bcb;
# MAGIC CREATE SCHEMA  IF NOT EXISTS indicadores_bcb.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS indicadores_bcb.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS indicadores_bcb.bronze.checkpoints;
# MAGIC
# MAGIC -- registro de cada extração: a prova da conferência landing x API (as três séries escrevem aqui em paralelo,
# MAGIC -- só com append, que no Delta não conflita)
# MAGIC CREATE TABLE IF NOT EXISTS indicadores_bcb.bronze.conferencia_extracao (
# MAGIC   serie             STRING    COMMENT 'Código da série no SGS',
# MAGIC   extracao          STRING    COMMENT 'Carimbo UTC da execução que chamou a API',
# MAGIC   ano               INT       COMMENT 'Fatia pedida à API',
# MAGIC   registros_api     INT       COMMENT 'Quantos registros a API devolveu',
# MAGIC   registros_arquivo INT       COMMENT 'Quantos registros o arquivo gravado tem, relido do volume',
# MAGIC   arquivo           STRING    COMMENT 'Arquivo gravado na landing (nulo quando nada foi gravado)',
# MAGIC   situacao          STRING    COMMENT 'gravado, igual ao último arquivo: nada gravado, ou sem dados na API',
# MAGIC   primeira_data     STRING,
# MAGIC   ultima_data       STRING,
# MAGIC   conferido_em      TIMESTAMP
# MAGIC )
# MAGIC COMMENT 'Uma linha por série, ano e extração: o que a API devolveu e o que chegou à landing';

# COMMAND ----------

import datetime as dt
import hashlib
import json
import os
import time

import requests
from pyspark.sql import functions as F

from series import CATALOGO, SERIES

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros
# MAGIC | Parâmetro | Onde é definido no Job | Por que é parâmetro |
# MAGIC |---|---|---|
# MAGIC | `serie` | `base_parameters` de cada task | o mesmo notebook roda uma vez por série, em paralelo |
# MAGIC | `ano_inicio`, `ano_fim` | parâmetro do Job | trazer outro período é rodar com outro valor, para todas as séries de uma vez |
# MAGIC | `extrair` | parâmetro do Job | `nao` reprocessa a Bronze só com a landing, sem chamar a API |
# MAGIC
# MAGIC Quem vence: parâmetro do Job > `base_parameters` da task > default do widget.

# COMMAND ----------

dbutils.widgets.dropdown("serie", "1", list(SERIES))
dbutils.widgets.text("ano_inicio", "2016")
dbutils.widgets.text("ano_fim", "2026")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

SERIE      = dbutils.widgets.get("serie")
ANO_INICIO = int(dbutils.widgets.get("ano_inicio"))
ANO_FIM    = int(dbutils.widgets.get("ano_fim"))
EXTRAIR    = dbutils.widgets.get("extrair") == "sim"

if SERIE not in SERIES:
    raise ValueError(f"Série {SERIE} não está no contrato (series.py): {list(SERIES)}")
if ANO_INICIO > ANO_FIM:
    raise ValueError(f"ano_inicio ({ANO_INICIO}) maior que ano_fim ({ANO_FIM})")

cfg         = SERIES[SERIE]
API         = f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{SERIE}/dados"
LANDING     = f"/Volumes/{CATALOGO}/bronze/landing/sgs/{SERIE}"
CKPT        = f"/Volumes/{CATALOGO}/bronze/checkpoints/sgs/{SERIE}"
TABELA      = f"{CATALOGO}.bronze.sgs_{SERIE}_raw"
CONFERENCIA = f"{CATALOGO}.bronze.conferencia_extracao"

print(f"serie={SERIE} ({cfg['nome']})  anos={ANO_INICIO}-{ANO_FIM}  extrair={EXTRAIR}")
print(f"  {API}\n  -> {LANDING}/ano=AAAA/\n  -> {TABELA}\n  ckpt {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Uma chamada que sabe falhar
# MAGIC | Resposta | O que significa | O que fazer |
# MAGIC |---|---|---|
# MAGIC | `200` | lista de `{"data", "valor"}` | conferir e gravar |
# MAGIC | `404` com `Value(s) not found` | não há valor na janela (ex.: ano que ainda não começou) | 0 registros, sem arquivo |
# MAGIC | `429` e `5xx` | excesso de chamadas ou servidor instável | esperar e tentar de novo (1, 2, 4, 8, 16 s) |
# MAGIC | `406` e outros `4xx` | o **pedido** está errado (ex.: janela maior que 10 anos) | falhar na hora |

# COMMAND ----------

CABECALHO = {"User-Agent": "lakehouse-indicadores-bcb (projeto de estudo)", "Accept": "application/json"}


def chamar(params, tentativas=5):
    for i in range(tentativas):
        try:
            r = requests.get(API, params=params, headers=CABECALHO, timeout=60)
        except requests.RequestException as erro:
            print(f"  erro de rede ({erro.__class__.__name__}), nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 404 and "not found" in r.text.lower():
            return None                      # janela sem valores: resposta legítima
        r.raise_for_status()
        return r
    raise RuntimeError(f"API indisponível após {tentativas} tentativas: {params}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Um ano: pedir, conferir, gravar
# MAGIC A conferência acontece **antes** de gravar: arquivo que não passou nunca chega à landing.

# COMMAND ----------

def janela(ano):
    hoje = dt.date.today()
    fim = min(dt.date(ano, 12, 31), hoje)
    return {"formato": "json", "dataInicial": f"01/01/{ano}", "dataFinal": fim.strftime("%d/%m/%Y")}


def conferir(registros, ano):
    """Confere o que a API devolveu. Levanta erro se algo não bate."""
    datas = [dt.datetime.strptime(r["data"], "%d/%m/%Y").date() for r in registros]
    if len(set(datas)) != len(datas):
        raise ValueError(f"{ano}: a API devolveu data repetida")
    fora = [d for d in datas if d.year != ano]
    if fora:
        raise ValueError(f"{ano}: {len(fora)} datas fora da janela pedida, ex.: {fora[0]}")
    if cfg["periodicidade"] == "mensal" and ano < dt.date.today().year and len(registros) != 12:
        raise ValueError(f"{ano}: série mensal com {len(registros)} meses num ano fechado (esperado 12)")
    return min(datas).isoformat(), max(datas).isoformat()


def ultimo_hash(pasta):
    if not os.path.isdir(pasta):
        return None
    arquivos = sorted(f for f in os.listdir(pasta) if f.endswith(".json"))
    if not arquivos:
        return None
    with open(os.path.join(pasta, arquivos[-1]), "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def extrair_ano(ano, carimbo):
    params   = janela(ano)
    resposta = chamar(params)
    if resposta is None:
        return {"ano": ano, "registros_api": 0, "registros_arquivo": 0, "arquivo": None,
                "situacao": "sem dados na API", "primeira_data": None, "ultima_data": None}

    registros = resposta.json()
    primeira, ultima = conferir(registros, ano)

    pasta = f"{LANDING}/ano={ano}"
    hash_novo = hashlib.sha256(resposta.content).hexdigest()
    if hash_novo == ultimo_hash(pasta):
        return {"ano": ano, "registros_api": len(registros), "registros_arquivo": len(registros),
                "arquivo": None, "situacao": "igual ao último arquivo: nada gravado",
                "primeira_data": primeira, "ultima_data": ultima}

    destino = f"{pasta}/extracao={carimbo}.json"
    os.makedirs(pasta, exist_ok=True)
    with open(destino, "wb") as f:
        f.write(resposta.content)                      # byte a byte, como veio

    with open(destino, "rb") as f:                     # conferência do que foi gravado
        relidos = len(json.loads(f.read()))
    if relidos != len(registros):
        os.remove(destino)
        raise ValueError(f"{ano}: API devolveu {len(registros)}, arquivo relido tem {relidos}")

    return {"ano": ano, "registros_api": len(registros), "registros_arquivo": relidos,
            "arquivo": destino, "situacao": "gravado", "primeira_data": primeira, "ultima_data": ultima}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · O período inteiro
# MAGIC Um ano que falha não para os outros: o erro é anotado e o loop segue. No fim, se houver falha, o notebook
# MAGIC termina em vermelho e o Job avisa. A pausa de 1 segundo é educação com a API pública.
# MAGIC
# MAGIC Toda extração fica registrada em `bronze.conferencia_extracao`: é a prova da conferência landing x API.

# COMMAND ----------

if EXTRAIR:
    carimbo = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    resultados, falhas = [], []
    for ano in range(ANO_INICIO, ANO_FIM + 1):
        try:
            r = extrair_ano(ano, carimbo)
            resultados.append(r)
            print(f"✓ {ano}  api={r['registros_api']:>4}  arquivo={r['registros_arquivo']:>4}  {r['situacao']}")
        except Exception as erro:
            falhas.append((ano, str(erro)))
            print(f"✗ {ano}  {erro}")
        time.sleep(1)

    if resultados:
        campos = ["ano", "registros_api", "registros_arquivo", "arquivo", "situacao", "primeira_data", "ultima_data"]
        linhas = [(SERIE, carimbo, *[r[c] for c in campos]) for r in resultados]
        (spark.createDataFrame(linhas,
                               "serie string, extracao string, ano int, registros_api int, registros_arquivo int, "
                               "arquivo string, situacao string, primeira_data string, ultima_data string")
              .withColumn("conferido_em", F.current_timestamp())
              .write.mode("append").saveAsTable(CONFERENCIA))

    total = sum(r["registros_api"] for r in resultados)
    novos = sum(1 for r in resultados if r["situacao"] == "gravado")
    print(f"total {total} registros na API · {novos} arquivo(s) novo(s) na landing")
    if falhas:
        raise Exception(f"{len(falhas)} ano(s) falharam: {falhas}")
else:
    print("extrair=nao: usando só o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Landing → Bronze com Auto Loader
# MAGIC A resposta do SGS é uma lista JSON: com `multiLine`, cada elemento vira uma linha. A Bronze guarda `data` e
# MAGIC `valor` como **texto**, do jeito que vieram; quem converte é a Silver. Duas colunas técnicas dizem de onde e
# MAGIC quando cada linha chegou. O checkpoint lembra os arquivos já lidos: rodar de novo sem arquivo novo carrega 0 linhas.

# COMMAND ----------

def carregar_bronze():
    antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
            .option("cloudFiles.schemaHints", "data STRING, valor STRING")
            .option("cloudFiles.partitionColumns", "ano")
            .load(LANDING + "/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
            .option("checkpointLocation", CKPT)
            .trigger(availableNow=True)
            .toTable(TABELA)
    ).awaitTermination()
    depois = spark.table(TABELA).count()
    print(f"{TABELA}\n  nesta execução: {depois - antes} linhas\n  total:          {depois} linhas")


if os.path.isdir(LANDING) and any(os.scandir(LANDING)):
    carregar_bronze()
else:
    raise FileNotFoundError(f"Landing vazia em {LANDING}: rode com extrair=sim")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências
# MAGIC **Bronze x landing:** cada arquivo da landing tem que ter, na Bronze, o mesmo número de linhas que a API
# MAGIC devolveu quando ele foi gravado.

# COMMAND ----------

display(spark.sql(f"""
    SELECT c.ano, c.extracao, c.registros_api, b.na_bronze, c.registros_api = b.na_bronze AS bate
    FROM {CONFERENCIA} AS c
    LEFT JOIN (SELECT _source_file, count(*) AS na_bronze FROM {TABELA} GROUP BY _source_file) AS b
      ON b._source_file LIKE concat('%', c.arquivo)
    WHERE c.serie = '{SERIE}' AND c.situacao = 'gravado'
    ORDER BY c.ano, c.extracao
"""))

divergentes = spark.sql(f"""
    SELECT count(*) FROM {CONFERENCIA} AS c
    LEFT JOIN (SELECT _source_file, count(*) AS na_bronze FROM {TABELA} GROUP BY _source_file) AS b
      ON b._source_file LIKE concat('%', c.arquivo)
    WHERE c.serie = '{SERIE}' AND c.situacao = 'gravado' AND coalesce(b.na_bronze, -1) <> c.registros_api
""").first()[0]
if divergentes:
    raise Exception(f"{divergentes} arquivo(s) com contagem diferente entre a API e a Bronze")
print("Bronze confere com a API em todos os arquivos.")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))
