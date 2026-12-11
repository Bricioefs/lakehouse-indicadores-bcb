"""Contrato de cada série do SGS (Banco Central) usada no lakehouse.

Arquivo Python comum (não é notebook): os notebooks da Bronze e da Silver importam daqui,
para que a lista de séries exista em um lugar só. Nova série = nova entrada neste dicionário.

As faixas plausíveis foram escritas a partir do dado (consulta à API de 2016 a 2025):
  - dólar PTAX venda (1): mínimo 3,05 e máximo 6,21 -> faixa 1 a 10
  - IPCA mensal (433): mínimo -0,68 e máximo 1,62  -> faixa -2 a 3
  - Selic acumulada no mês (4390): mínimo 0,13 e máximo 1,28 -> faixa 0 a 3
"""

CATALOGO = "indicadores_bcb"

SERIES = {
    "1": {
        "nome": "Dólar americano (venda) - PTAX",
        "unidade": "R$ por US$",
        "periodicidade": "diaria",
        "faixa": (1.0, 10.0),
    },
    "433": {
        "nome": "IPCA - variação mensal",
        "unidade": "% a.m.",
        "periodicidade": "mensal",
        "faixa": (-2.0, 3.0),
    },
    "4390": {
        "nome": "Selic acumulada no mês",
        "unidade": "% a.m.",
        "periodicidade": "mensal",
        "faixa": (0.0, 3.0),
    },
}
