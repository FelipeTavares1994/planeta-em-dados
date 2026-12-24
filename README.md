# Planeta em Dados

Dashboards sobre clima, desmatamento, aquecimento global e gelo polar, com dados públicos
atualizados por pipelines em Python/Spark no Databricks e publicados no GitHub Pages.

**Pipeline:** APIs públicas → notebooks no Databricks (tabelas Delta) → `data/*.json` → `index.html`

| Notebook | Fonte | Gera |
|---|---|---|
| `notebooks/01_clima_open_meteo.py` | Open-Meteo | `data/clima.json` |
| `notebooks/02_desmatamento_banco_mundial.py` | Banco Mundial / FAO | `data/desmatamento.json` |
| `notebooks/03_aquecimento_global.py` | NASA GISTEMP, NOAA, Our World in Data | `data/aquecimento.json` |
| `notebooks/04_gelo_antartica.py` | NSIDC | `data/antartica.json` |
| `notebooks/05_mapa_temperatura.py` | NASA GISTEMP em grade | `data/mapa_temperatura.json` |
| `notebooks/06_panorama_planeta.py` | tabelas acima + NOAA (oceano), NSIDC (Ártico), MapBiomas | `data/panorama.json` |

Ordem no job: 01 a 05, depois o 06 (ele lê as tabelas Delta dos anteriores).

O mapa-múndi fica fixo em `data/mapa-mundo.json`; os outros arquivos de `data/` são gerados pelos notebooks.
