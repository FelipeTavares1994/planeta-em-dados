# Databricks notebook source
# Panorama do planeta (cards do topo do site)
# Junta, ano a ano, os indicadores principais num JSON só: data/panorama.json
#
# Rode DEPOIS dos outros notebooks, porque ele lê as tabelas Delta que eles criam:
#   floresta_paises (desmatamento), temperatura_planeta e co2_atmosfera (aquecimento),
#   gelo_antartica_diario (Antártica)
# E busca três fontes novas:
#   NOAA Climate at a Glance -> temperatura do oceano (anomalia vs média 1901-2000), API aberta
#   NSIDC Sea Ice Index v4   -> gelo do Ártico (mesmo formato do arquivo da Antártica)
#   MapBiomas                -> floresta na Mata Atlântica. Não tem API: baixe 1x por ano a planilha
#                               "ATLANTIC FOREST LAW - COBERTURA" em brasil.mapbiomas.org/estatisticas
#                               e suba num Volume do Databricks (caminho em ARQUIVO_MAPBIOMAS).
#
# Antes de rodar: mesmo secret dos outros notebooks e troque GITHUB_REPO.

import base64
import io
import json
from datetime import datetime, timezone

import pandas as pd
import requests

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/panorama.json"
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")
ARQUIVO_MAPBIOMAS = "/Volumes/workspace/default/arquivos/mapbiomas_mata_atlantica.xlsx"  # ajuste
ANO_ATUAL = datetime.now().year

indicadores = []

def adicionar(id_, nome, unidade, fonte, df, coluna_ano, coluna_valor, casas=1, melhor="maior"):
    """Guarda uma série anual (ano, valor). 'melhor' diz se subir é bom ou ruim (pra cor do card)."""
    serie = (df[[coluna_ano, coluna_valor]].dropna()
             .rename(columns={coluna_ano: "ano", coluna_valor: "valor"}))
    serie["ano"] = serie["ano"].astype(int)
    serie["valor"] = serie["valor"].astype(float).round(casas)
    indicadores.append({
        "id": id_, "nome": nome, "unidade": unidade, "fonte": fonte, "casas": casas, "melhor": melhor,
        "serie": serie.sort_values("ano").to_dict(orient="records"),
    })
    print(f"{nome}: {len(serie)} anos ({serie['ano'].min()}-{serie['ano'].max()})")

def tentar(nome, func):
    # Se uma fonte cair, o resto do panorama continua sendo publicado
    try:
        func()
    except Exception as e:
        print(f"AVISO - {nome} ficou de fora nesta rodada: {e}")

# 1. Floresta no mundo (hectares) - da tabela do notebook de desmatamento
def floresta_mundo():
    df = spark.sql("SELECT ano, floresta_km2 * 100 AS hectares FROM floresta_paises WHERE iso3 = 'WLD'").toPandas()
    adicionar("floresta_mundo", "Floresta no mundo", "ha", "Banco Mundial / FAO", df, "ano", "hectares", 0)
tentar("floresta no mundo", floresta_mundo)

# 2. Mata Atlântica (hectares de formação florestal) - planilha do MapBiomas
def mata_atlantica():
    planilhas = pd.read_excel(ARQUIVO_MAPBIOMAS, sheet_name=None)
    # pega a aba que tem colunas de ano (1985, 1986, ...)
    for aba, df in planilhas.items():
        anos = [c for c in df.columns if str(c).strip().isdigit() and 1980 <= int(str(c).strip()) <= ANO_ATUAL]
        if anos:
            break
    else:
        raise ValueError("não achei colunas de ano na planilha do MapBiomas")
    colunas_texto = [c for c in df.columns if df[c].dtype == object]
    eh_floresta = df[colunas_texto].astype(str).apply(
        lambda col: col.str.contains("Formação Florestal|Forest Formation", case=False, regex=True)).any(axis=1)
    total = df.loc[eh_floresta, anos].sum()
    serie = pd.DataFrame({"ano": [int(str(a).strip()) for a in total.index], "hectares": total.values})
    adicionar("mata_atlantica", "Floresta na Mata Atlântica", "ha", "MapBiomas", serie, "ano", "hectares", 0)
tentar("Mata Atlântica", mata_atlantica)

# 3. Temperatura do planeta e CO2 - das tabelas do notebook de aquecimento
def temperatura_e_co2():
    adicionar("temp_planeta", "Temperatura do planeta", "°C", "NASA GISTEMP (vs 1951-1980)",
              spark.table("temperatura_planeta").toPandas(), "ano", "anomalia_c", 2, melhor="menor")
    adicionar("co2", "CO₂ no ar", "ppm", "NOAA Mauna Loa",
              spark.table("co2_atmosfera").toPandas(), "ano", "co2_ppm", 1, melhor="menor")
tentar("temperatura e CO2", temperatura_e_co2)

# 4. Temperatura do oceano - NOAA Climate at a Glance (média de 12 meses terminando em dezembro = ano)
def oceano():
    url = (f"https://www.ncei.noaa.gov/access/monitoring/climate-at-a-glance/global/time-series/"
           f"globe/tavg/ocean/12/12/1880-{ANO_ATUAL}/data.json")
    dados = requests.get(url, timeout=60).json()["data"]
    linhas = []
    for chave, v in dados.items():
        valor = v["anomaly"] if isinstance(v, dict) else v
        linhas.append({"ano": int(str(chave)[:4]), "anomalia": float(valor)})
    adicionar("temp_oceano", "Temperatura do oceano", "°C", "NOAA (vs média 1901-2000)",
              pd.DataFrame(linhas), "ano", "anomalia", 2, melhor="menor")
tentar("oceano", oceano)

# 5. Gelo da Antártica e do Ártico (km², média do ano)
def gelo_antartica():
    df = spark.sql("""
        SELECT ano, AVG(extensao_mkm2) * 1e6 AS km2
        FROM gelo_antartica_diario WHERE ano >= 1979 GROUP BY ano
    """).toPandas()
    df = df[df["ano"] < ANO_ATUAL]   # ano em andamento distorce a média
    adicionar("gelo_antartica", "Gelo do mar na Antártica", "km²", "NSIDC", df, "ano", "km2", 0)
tentar("gelo da Antártica", gelo_antartica)

def gelo_artico():
    url = "https://noaadata.apps.nsidc.org/NOAA/G02135/north/daily/data/N_seaice_extent_daily_v4.0.csv"
    r = requests.get(url, timeout=120); r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text), skiprows=[1], skipinitialspace=True)
    df.columns = [c.strip() for c in df.columns]
    df = df[(df["Year"] >= 1979) & (df["Year"] < ANO_ATUAL)]
    anual = df.groupby("Year")["Extent"].mean().mul(1e6).reset_index()
    adicionar("gelo_artico", "Gelo do mar no Ártico", "km²", "NSIDC", anual, "Year", "Extent", 0)
tentar("gelo do Ártico", gelo_artico)

# 6. Salvar também em Delta (formato longo, bom pra SQL)
longo = pd.DataFrame([{"indicador": i["id"], "ano": p["ano"], "valor": p["valor"]}
                      for i in indicadores for p in i["serie"]])
spark.createDataFrame(longo).write.mode("overwrite").saveAsTable("panorama_planeta")
display(spark.sql("SELECT indicador, MIN(ano) inicio, MAX(ano) fim, COUNT(*) anos FROM panorama_planeta GROUP BY indicador"))

# 7. Enviar o JSON para o GitHub
resultado = {"atualizado_em": datetime.now(timezone.utc).isoformat(), "indicadores": indicadores}
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}
atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None
conteudo = base64.b64encode(json.dumps(resultado, ensure_ascii=False).encode()).decode()
corpo = {"message": f"Atualiza panorama {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha
resp = requests.put(api, headers=headers, json=corpo, timeout=60)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
