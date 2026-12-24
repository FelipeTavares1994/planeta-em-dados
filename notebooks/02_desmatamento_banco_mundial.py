# Databricks notebook source
# Dashboard de desmatamento no planeta (Banco Mundial -> GitHub Pages)
# Fonte: API do Banco Mundial (gratuita, sem chave). Dados de área florestal da FAO.
#   AG.LND.FRST.K2 = área de floresta (km²)
#   AG.LND.FRST.ZS = área de floresta (% do território)
# Antes de rodar: mesmo secret do notebook de clima (scope "portfolio", key "github_token")
# e troque GITHUB_REPO pelo seu "usuario/repositorio".

import base64
import json
from datetime import datetime, timezone

import requests

GITHUB_REPO = "FelipeTavares1994/planeta-em-dados"
CAMINHO_ARQUIVO = "data/desmatamento.json"
TOKEN = dbutils.secrets.get(scope="portfolio", key="github_token")

ANO_INICIAL = 1990
ANO_FINAL = datetime.now().year

# 1. Buscar dados no Banco Mundial
def buscar_indicador(codigo):
    url = f"https://api.worldbank.org/v2/country/all/indicator/{codigo}"
    params = {"format": "json", "per_page": 20000, "date": f"{ANO_INICIAL}:{ANO_FINAL}"}
    r = requests.get(url, params=params, timeout=60)
    r.raise_for_status()
    return r.json()[1]  # posição 0 = metadados, posição 1 = dados

# Lista de países de verdade (a API mistura países com regiões e agregados)
def buscar_paises():
    r = requests.get("https://api.worldbank.org/v2/country",
                     params={"format": "json", "per_page": 400}, timeout=60)
    r.raise_for_status()
    return {p["id"]: p["region"]["value"] for p in r.json()[1]
            if p["region"]["value"] != "Aggregates"}

paises = buscar_paises()
km2 = buscar_indicador("AG.LND.FRST.K2")
pct = buscar_indicador("AG.LND.FRST.ZS")

pct_idx = {(d["countryiso3code"], d["date"]): d["value"] for d in pct}

linhas = []
for d in km2:
    iso = d["countryiso3code"]
    if d["value"] is None or not iso:
        continue
    eh_pais = iso in paises
    if not eh_pais and iso != "WLD":   # mantém países + total do mundo
        continue
    linhas.append((iso, d["country"]["value"], paises.get(iso, "Mundo"),
                   int(d["date"]), float(d["value"]), pct_idx.get((iso, d["date"]))))

# 2. Salvar no Delta (parte de engenharia)
df = spark.createDataFrame(
    linhas,
    "iso3 string, pais string, regiao string, ano int, floresta_km2 double, floresta_pct double",
)
df.write.mode("overwrite").saveAsTable("floresta_paises")
df.createOrReplaceTempView("floresta")

# 3. Indicadores com SQL
# Série do mundo
mundo = spark.sql("""
    SELECT ano, floresta_km2, floresta_pct
    FROM floresta WHERE iso3 = 'WLD' ORDER BY ano
""").toPandas()

# Perda/ganho por país entre o primeiro e o último ano com dado
variacao = spark.sql(f"""
    WITH ini AS (
        SELECT iso3, floresta_km2 AS km2_ini FROM floresta WHERE ano = {ANO_INICIAL}
    ),
    fim AS (
        SELECT iso3, pais, regiao, ano AS ano_fim, floresta_km2 AS km2_fim, floresta_pct AS pct_fim
        FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY iso3 ORDER BY ano DESC) rn
            FROM floresta
        ) WHERE rn = 1
    )
    SELECT f.iso3, f.pais, f.regiao, f.ano_fim, i.km2_ini, f.km2_fim, f.pct_fim,
           f.km2_fim - i.km2_ini AS variacao_km2,
           ROUND((f.km2_fim - i.km2_ini) / i.km2_ini * 100, 2) AS variacao_pct
    FROM fim f JOIN ini i USING (iso3)
    WHERE f.iso3 <> 'WLD' AND i.km2_ini > 0
""").toPandas()

display(variacao.sort_values("variacao_km2").head(15))

# 4. Montar o JSON pro dashboard
resultado = {
    "atualizado_em": datetime.now(timezone.utc).isoformat(),
    "fonte": "Banco Mundial / FAO - AG.LND.FRST.K2 e AG.LND.FRST.ZS",
    "mundo": mundo.to_dict(orient="records"),
    "maiores_perdas": variacao.sort_values("variacao_km2").head(15).to_dict(orient="records"),
    "maiores_ganhos": variacao.sort_values("variacao_km2", ascending=False).head(15).to_dict(orient="records"),
    "por_regiao": variacao.groupby("regiao")[["km2_ini", "km2_fim", "variacao_km2"]]
                          .sum().reset_index().to_dict(orient="records"),
    "paises": variacao.to_dict(orient="records"),
    # série ano a ano de cada país (pra filtrar no dashboard)
    "serie_por_pais": spark.sql("""
        SELECT iso3, pais, regiao, ano, floresta_km2, floresta_pct
        FROM floresta WHERE iso3 <> 'WLD' ORDER BY iso3, ano
    """).toPandas().to_dict(orient="records"),
}

# 5. Enviar o JSON para o GitHub
api = f"https://api.github.com/repos/{GITHUB_REPO}/contents/{CAMINHO_ARQUIVO}"
headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}

atual = requests.get(api, headers=headers, timeout=30)
sha = atual.json().get("sha") if atual.status_code == 200 else None

conteudo = base64.b64encode(
    json.dumps(resultado, ensure_ascii=False, indent=2, default=str).encode()
).decode()
corpo = {"message": f"Atualiza desmatamento {resultado['atualizado_em'][:10]}", "content": conteudo}
if sha:
    corpo["sha"] = sha

resp = requests.put(api, headers=headers, json=corpo, timeout=30)
resp.raise_for_status()
print("JSON enviado para o GitHub:", resp.json()["content"]["html_url"])
