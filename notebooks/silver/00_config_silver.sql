-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Camada prata · configuração
-- MAGIC
-- MAGIC Cria o schema `workspace.ftr_silver_ft__privad`. Padrão de todos os notebooks prata:
-- MAGIC
-- MAGIC * **Origem**: a carga mais recente da bronze (`workspace.ftr_bronze_api_mundo`). Se essa carga já foi processada, o notebook não faz nada.
-- MAGIC * **Colunas em português e com tipo** (INT, DOUBLE, DATE, TIMESTAMP...). Textos vazios viram `NULL`; códigos de "sem dado" (como `***` da NASA) também.
-- MAGIC * **Gravação com `MERGE`** pela chave de cada tabela: atualiza o que já existe e insere o que é novo (sem duplicar).
-- MAGIC * **Colunas de controle**: `fonte`, `data_carga_bronze` (de qual carga da bronze a linha veio) e `data_atualizacao` (quando foi gravada na prata).
-- MAGIC * **Retenção de 3 meses**: linhas que a fonte não manda há mais de 3 meses são apagadas, e o histórico de versões (time travel) também fica 90 dias.
-- MAGIC
-- MAGIC Os outros notebooks rodam este com `%run ./00_config_silver`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.ftr_silver_ft__privad
COMMENT 'Camada prata do Planeta em Dados: dados da bronze limpos, com colunas em português, tipos corretos e sem duplicatas. Retenção de 3 meses.'
