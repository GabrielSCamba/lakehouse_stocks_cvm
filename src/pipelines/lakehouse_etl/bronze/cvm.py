"""Bronze da CVM: uma streaming table por tabela de origem, lida pelo Auto Loader.

Origem (landing, ver src/lakehouse_stocks_cvm/ingestion/cvm.py):
  /Volumes/<catálogo>/landing/cvm/<conjunto>/<tabela>/ano=<ano>/<arquivo>__v<versão>.csv.gz

Destino: <catálogo>.bronze.cvm_<conjunto>_<tabela>  (ex.: dev.bronze.cvm_dfp_bpa_con)

Só as tabelas listadas em BRONZE_TABLES viram tabelas bronze. A landing guarda tudo o que a CVM
publica (110 tabelas), mas a Free Edition limita a 100 tabelas por schema e 500 na conta, e cada
streaming table conta 2 (a tabela + a materialização interna). Para trazer outra tabela da landing
(ex.: fre/remuneracao_total_orgao), basta incluí-la na lista e fazer o deploy.

Regras da bronze:
- todas as colunas como STRING, exatamente como a CVM publica (a tipagem fica na silver);
- nada é descartado nem deduplicado: cada republicação semanal da CVM entra de novo, com sua
  versão em _versao; a silver fica só com a mais recente;
- colunas de controle: _ano (da pasta ano=), _versao, _arquivo, _arquivo_modificado_em, _ingerido_em.
"""

import re

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path")  # noqa: F821  (spark é injetado pelo pipeline)
CVM_ROOT = f"{LANDING}/cvm"

# Demonstrações do DFP (anual) e do ITR (trimestral). Consolidado (_con) e individual (_ind):
# empresas sem controladas só publicam o individual. DFC: cada empresa usa um método (md ou mi).
_DEMONSTRACOES = [
    "bpa_con", "bpa_ind",  # balanço: ativo
    "bpp_con", "bpp_ind",  # balanço: passivo e patrimônio líquido
    "dre_con", "dre_ind",  # resultado
    "dfc_md_con", "dfc_md_ind", "dfc_mi_con", "dfc_mi_ind",  # fluxo de caixa (método direto/indireto)
    "composicao_capital",  # quantidade de ações (para o valor de mercado)
]  # fmt: skip

BRONZE_TABLES = {
    "cad": ["cad_cia_aberta"],  # cadastro das companhias
    "dfp": _DEMONSTRACOES,
    "itr": _DEMONSTRACOES,
    "fca": [
        "valor_mobiliario",  # tickers
        "geral",  # setor de atividade, situação do emissor
    ],
    "fre": [
        "distribuicao_dividendos",  # lucro, payout, dividendos
        "posicao_acionaria",  # acionistas e participações
    ],
}

CSV_OPTIONS = {
    "cloudFiles.format": "csv",
    "header": "true",
    "sep": ";",
    "encoding": "ISO-8859-1",
    "multiLine": "false",
    "mode": "PERMISSIVE",
    "cloudFiles.inferColumnTypes": "false",  # tudo STRING na bronze
    "cloudFiles.schemaEvolutionMode": "addNewColumns",  # a CVM às vezes inclui colunas novas
    "pathGlobFilter": "*.csv.gz",
}


def _with_control_columns(df: DataFrame) -> DataFrame:
    path = F.col("_metadata.file_path")
    return (
        df.withColumn("_ano", F.regexp_extract(path, r"/ano=(\d{4})/", 1).cast("int"))
        .withColumn("_versao", F.regexp_extract(path, r"__v(\d{8}T\d{6}Z)\.csv\.gz$", 1))
        .withColumn("_arquivo", path)
        .withColumn("_arquivo_modificado_em", F.col("_metadata.file_modification_time"))
        .withColumn("_ingerido_em", F.current_timestamp())
    )


def _define_table(dataset: str, table: str) -> None:
    source = f"{CVM_ROOT}/{dataset}/{table}"
    name = "cvm_" + re.sub(r"[^a-z0-9_]", "_", f"{dataset}_{table}".lower())

    @dp.table(
        name=name,
        comment=f"CVM {dataset.upper()} / {table}: CSV bruto da CVM, todas as versões publicadas. Origem: {source}",
        table_properties={"fonte": "cvm", "conjunto": dataset},
    )
    def _bronze() -> DataFrame:
        reader = spark.readStream.format("cloudFiles")  # noqa: F821
        for key, value in CSV_OPTIONS.items():
            reader = reader.option(key, value)
        # _ano vem do caminho; a inferência de partição do Auto Loader fica desligada
        # para não criar uma coluna "ano" que pode colidir com colunas da própria CVM.
        return _with_control_columns(reader.option("cloudFiles.partitionColumns", "").load(source))


for _dataset, _tables in BRONZE_TABLES.items():
    for _table in _tables:
        _define_table(_dataset, _table)
