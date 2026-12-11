# Lakehouse Indicadores BCB — Selic x inflação x dólar

Pipeline medalhão no **Databricks Free Edition** que leva três séries do Banco Central da API até respostas
prontas na camada Gold, com conferência em cada camada, MERGE idempotente, data quality e um Job declarado
num `databricks.yml`.

Projeto final da trilha **Engenheiro de Dados Pleno — Aceleração EmpregaDados (Instituto NTA)**.

## A pergunta de negócio

> **Mês a mês e ano a ano, a Selic pagou acima da inflação (juro real positivo)? E quanto o real se
> desvalorizou frente ao dólar no mesmo período?**

É a pergunta por trás de toda conversa sobre "deixar o dinheiro no CDI", reajuste de contrato e custo de
importação: quanto o dinheiro rendeu de verdade, descontada a inflação, e quanto o câmbio andou.

## A API

[SGS — Sistema Gerenciador de Séries Temporais do Banco Central](https://dadosabertos.bcb.gov.br/dataset/sgs).
Pública, sem chave, resposta em JSON.

```
GET https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados?formato=json&dataInicial=dd/MM/aaaa&dataFinal=dd/MM/aaaa
→ [{"data": "02/01/2025", "valor": "6.1923"}, ...]
```

| Código | Série | Periodicidade | Unidade |
|---|---|---|---|
| `1` | Dólar americano (venda) — PTAX | diária (dias úteis) | R$ por US$ |
| `433` | IPCA — variação mensal | mensal | % a.m. |
| `4390` | Selic acumulada no mês | mensal | % a.m. |

O que a documentação e os testes mostraram antes do código:

- Série diária aceita **no máximo 10 anos** por pedido; acima disso a API responde `406`.
- Janela sem valores (ano que ainda não começou) responde `404` com `Value(s) not found`: é resposta legítima, e não erro.
- Não há endpoint de contagem nem data de revisão: a conferência e a versão foram decididas por escrito (abaixo).
- Volume: ~2.700 dias de dólar e ~130 meses de cada taxa mensal entre 2016 e 2026.

## Arquitetura

```
API SGS ──► landing (volume) ──► bronze ──────────────► silver ──────────────────► gold
            sgs/<serie>/         sgs_<serie>_raw        observacoes                 indicadores_mensais
            ano=AAAA/            (1 linha = 1 valor     (1 linha = 1 série/data,    resumo_anual
            extracao=<UTC>.json   de uma extração)       extração mais nova)
            bronze_ingestao.py (parâmetro serie)        silver_observacoes.py       gold_indicadores.sql
```

Catálogo `indicadores_bcb` no Unity Catalog, com os schemas `bronze`, `silver` e `gold` e os volumes
`bronze.landing` e `bronze.checkpoints`. Os notebooks criam tudo com `IF NOT EXISTS`: o primeiro run do Job
monta a estrutura sozinho.

| Camada | Objeto | Grão | Como grava |
|---|---|---|---|
| Landing | `/Volumes/indicadores_bcb/bronze/landing/sgs/<serie>/ano=AAAA/extracao=<UTC>.json` | 1 arquivo = 1 resposta da API para 1 série e 1 ano | arquivo novo só quando o conteúdo muda (hash) |
| Bronze | `bronze.sgs_1_raw`, `bronze.sgs_433_raw`, `bronze.sgs_4390_raw` | 1 linha = 1 valor de 1 extração, como texto | Auto Loader, `availableNow`, um checkpoint por série |
| Bronze | `bronze.conferencia_extracao` | 1 linha = 1 série, ano e extração | append |
| Silver | `silver.observacoes` | 1 linha = 1 série e 1 data | `MERGE` por `(serie, data)` com condição de versão |
| Silver | `silver.dq_resultados` | 1 linha = 1 regra, série e execução | append |
| Gold | `gold.indicadores_mensais` | 1 linha = 1 mês | `CREATE OR REPLACE` |
| Gold | `gold.resumo_anual` | 1 linha = 1 ano | `CREATE OR REPLACE` |

## Decisões

| Decisão | Escolha | Por quê |
|---|---|---|
| **Fatia (parâmetro da Bronze)** | código da série (`serie`) | é o recorte natural da API. Landing, checkpoint e tabela saem dele; ninguém escolhe caminho à mão |
| **Fatia da extração** | um pedido por série e por ano | fica longe do limite de 10 anos e deixa o caminho do arquivo determinístico |
| **Grão da Silver** | `(serie, data)` | é o que a API publica: um valor por data. Séries mensais usam o dia 1 do mês |
| **Chave do MERGE** | `(serie, data)` | estável: o Banco Central não muda a data de um valor publicado |
| **Versão** | `_extraido_em`, o carimbo UTC da extração, gravado no nome do arquivo | o SGS **não publica data de revisão**. Quando o BC revisa um valor, a extração mais nova traz o valor novo; o `MERGE` só atualiza se a extração for mais nova **e** o valor for diferente. Relida, a mesma informação não toca em nada |
| **Escopo da Silver** | tudo fica; só sai o que não tem como ser usado (valor que não é número, data no futuro) | a Silver é o registro limpo do que a fonte disse. Valor suspeito fica com marca e a Gold decide |
| **Escopo da Gold** | ignora linhas com `dq_valor_fora_da_faixa = true` | a resposta é sobre o comportamento normal das taxas; um erro de escala distorceria o acumulado do ano |
| **Juro real** | `(1 + selic) / (1 + ipca) − 1`, e acumulado por produto | é a equação de Fisher. Selic menos IPCA é só aproximação, e soma de taxas mensais não é taxa anual |
| **Credenciais** | não há | a API é pública e sem chave; nenhum token em notebook ou no repositório |

## Data quality (Silver)

Regras escritas depois de olhar o dado (consulta à API de 2016 a 2025): nenhuma data repetida, dólar entre
3,05 e 6,21, IPCA entre −0,68 e 1,62 (deflação existe: valor negativo é dado bom), Selic do mês entre 0,13 e 1,28.

| # | Regra | O que acontece com quem viola |
|---|---|---|
| 1 | `data` converte para `DATE` e não se repete na mesma extração | **o Job falha** |
| 2 | `valor` é número | **sai da Silver** |
| 3 | `data` não está no futuro | **sai da Silver** |
| 4 | `valor` dentro da faixa plausível da série (dólar 1–10, IPCA −2 a 3, Selic 0–3) | **fica, marcado** em `dq_valor_fora_da_faixa` |
| 5 | série diária sem sábado ou domingo | **fica, marcado** em `dq_fim_de_semana` |

Cada execução grava quantas linhas violaram cada regra em `silver.dq_resultados`.

## Conferências

| Onde | O que confere | Se não bater |
|---|---|---|
| Landing x API | datas dentro da janela, sem repetição, 12 meses nos anos fechados das séries mensais, arquivo relido com o mesmo número de registros da resposta | o arquivo não é gravado e o notebook falha |
| Bronze x landing | linhas de cada arquivo na Bronze = registros que a API devolveu (`bronze.conferencia_extracao`) | o notebook falha |
| Silver x Bronze | uma linha por data distinta válida da Bronze | o notebook falha |
| Idempotência | o 2º `MERGE` na mesma execução mexe em 0 linhas | o notebook falha |
| Gold x Silver | dias de dólar e meses de Selic e IPCA somam o mesmo nas duas Gold e na Silver (`assert_true`) | o notebook falha |

## O Job

`pipeline_indicadores_bcb`, declarado em [`databricks.yml`](databricks.yml):

```
bronze_dolar ──► silver_dolar ──┐
bronze_ipca  ──────────────────► silver_ipca ──┐
bronze_selic ─────────────────────────────────► silver_selic ──► gold
```

- As três Bronze rodam em paralelo (cada série tem landing, checkpoint e tabela próprios).
- As Silver rodam uma de cada vez: fazem `MERGE` na mesma tabela.
- Parâmetros do Job: `ano_inicio` (`2016`), `ano_fim` (`2026`), `extrair` (`sim`/`nao`). Parâmetro da task: `serie`.
- `extrair = nao` reprocessa a Bronze só com o que já está na landing, sem chamar a API.

## A resposta (gold.resumo_anual)

| Ano | Selic acum. | IPCA acum. | Juro real | Dólar no ano | Dias de PTAX |
|---|---:|---:|---:|---:|---:|
| 2016 | 14,03% | 6,29% | **7,28%** | −19,30% | 251 |
| 2017 | 9,96% | 2,95% | **6,81%** | +1,07% | 249 |
| 2018 | 6,42% | 3,75% | **2,58%** | +18,51% | 250 |
| 2019 | 5,95% | 4,31% | **1,57%** | +4,44% | 253 |
| 2020 | 2,75% | 4,52% | **−1,69%** | +29,23% | 251 |
| 2021 | 4,44% | 10,06% | **−5,11%** | +8,09% | 251 |
| 2022 | 12,38% | 5,78% | **6,23%** | −7,34% | 251 |
| 2023 | 13,03% | 4,62% | **8,04%** | −9,40% | 249 |
| 2024 | 10,89% | 4,83% | **5,78%** | +26,59% | 253 |
| 2025 | 14,33% | 4,26% | **9,66%** | −11,37% | 252 |
| 2026* | 11,68% | 4,10% | **7,29%** | +5,47% | 235 |

\* ano em andamento (`ano_completo = false`): acumulado só dos meses já publicados.

**Leitura:** a Selic venceu a inflação em 9 dos 10 anos fechados. As exceções foram **2020 e 2021**, com a Selic
na mínima histórica (2%) e a inflação da pandemia: o juro real foi de −1,69% e −5,11%. O maior juro real da
série é o de 2025 (9,66%). O dólar não acompanha o juro: o real perdeu mais valor em 2020 (+29%), em 2024
(+27%) e em 2018 (+19%), e se valorizou em 2016, 2022, 2023 e 2025.

![Consulta à gold.resumo_anual no SQL Editor](docs/gold_resumo_anual.png)

## Execução no Databricks Free Edition

Deploy do bundle (target `dev`) a partir do Git folder e duas execuções seguidas do Job, todas as 7 tasks
com **Succeeded**.

**1ª execução:** extração de 2016 a 2026 das três séries, criação do catálogo, volumes e tabelas. As Bronze
levaram ~7 min (uma chamada à API por série e por ano, com pausa de 1 s entre elas).

![1ª execução do Job](docs/job_run_1.png)

**2ª execução (idempotência):** rodada logo em seguida, também toda verde. Fatia com o mesmo conteúdo da
extração anterior não gera arquivo novo (comparação por hash), o Auto Loader só lê arquivo que ainda não
conhece, e cada task Silver só termina verde se o 2º `MERGE` mexer em 0 linhas. As Bronze caíram de ~7 min
para ~1 min.

![2ª execução do Job](docs/job_run_2.png)

## Como rodar

**Pré-requisito:** uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition).

**Pelo navegador (Git folder):**

1. *Workspace › sua pasta › Create › Git folder*, com a URL deste repositório.
2. Abra o `databricks.yml` dentro da pasta. No painel do bundle, ao lado: **Deploy** (target `dev`).
3. No mesmo painel, **Run** no `pipeline_indicadores_bcb`. O primeiro run cria o catálogo, os volumes e as tabelas.
4. Rode de novo: a extração não grava arquivo novo, a Bronze carrega 0 linhas e o `MERGE` mexe em 0 linhas.

**Pelo terminal ([Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)):**

```bash
git clone https://github.com/Bricioefs/lakehouse-indicadores-bcb.git
cd lakehouse-indicadores-bcb
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run pipeline_indicadores_bcb -t dev
# outro período:
databricks bundle run pipeline_indicadores_bcb -t dev --params ano_inicio=2020,ano_fim=2026
```

**Para consultar a resposta:**

```sql
SELECT ano, ano_completo, selic_acumulada_pct, ipca_acumulado_pct, juro_real_acumulado_pct, dolar_var_ano_pct
FROM indicadores_bcb.gold.resumo_anual
ORDER BY ano;
```

## Estrutura

```
lakehouse-indicadores-bcb/
├── databricks.yml                 # bundle: o Job, as tasks, os parâmetros e as dependências
├── notebooks/
│   ├── series.py                  # contrato das séries (nome, unidade, periodicidade, faixa plausível)
│   ├── bronze_ingestao.py         # API -> landing -> Bronze, parâmetro serie
│   ├── silver_observacoes.py      # Bronze -> Silver: tipos, data quality, MERGE, conferências
│   └── gold_indicadores.sql       # Silver -> Gold: duas tabelas em SQL, com conferência
└── README.md
```

## Origem dos dados

Banco Central do Brasil — SGS. Dados públicos, disponíveis no
[Portal de Dados Abertos do BCB](https://dadosabertos.bcb.gov.br/).
