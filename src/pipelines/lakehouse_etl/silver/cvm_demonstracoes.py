"""Silver: demonstrações financeiras da CVM (DFP + ITR) numa tabela única, tipada e sem duplicatas.

<catálogo>.silver.cvm_demonstracoes — uma linha por empresa x documento x período x conta contábil.

Origem: as tabelas bronze de balanço (BPA, BPP), resultado (DRE) e fluxo de caixa (DFC_MD, DFC_MI),
consolidadas (_con) e individuais (_ind), do DFP (anual) e do ITR (trimestral).

Regras:
- Versão: a CVM republica o arquivo do ano toda semana e a bronze guarda todas as republicações.
  Fica só a mais recente de cada ano (_versao); dentro dela, a versão mais recente de cada documento
  (VERSAO, quando a empresa reapresenta).
- Período: só ORDEM_EXERC = 'ÚLTIMO' (o período do documento). 'PENÚLTIMO' é a coluna comparativa
  do período anterior, que já existe no documento daquele período.
- No ITR a DRE e o DFC trazem o trimestre (3 meses) e o acumulado do ano; os dois ficam, e a coluna
  meses diz qual é qual. Balanços (BPA/BPP) são uma foto na data: dt_ini_exerc e meses ficam nulos.
- Linhas repetidas idênticas, que existem nos arquivos da CVM, são removidas.
- valor em reais: VL_CONTA x 1000 quando ESCALA_MOEDA = 'MIL', exceto o lucro por ação (contas 3.99...),
  que a CVM publica sempre em reais por ação, qualquer que seja a escala do documento.
- Erros de origem: em cerca de 220 de 17,9 milhões de linhas a CVM traz a mesma conta duas vezes no
  mesmo documento com valores diferentes. As duas linhas ficam (não há como saber a certa); quem
  agrega deve tratar (ex.: max_by por conta).
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)

DEMONSTRACOES = ["bpa", "bpp", "dre", "dfc_md", "dfc_mi"]
FONTES = ["dfp", "itr"]
TIPOS = {"con": True, "ind": False}  # sufixo -> consolidado?


def _latest_file_version(df: DataFrame) -> DataFrame:
    """Só as linhas da republicação mais recente de cada ano."""
    w = Window.partitionBy("_ano")
    return df.withColumn("_max_versao", F.max("_versao").over(w)).filter("_versao = _max_versao").drop("_max_versao")


def _read(fonte: str, demonstracao: str, sufixo: str) -> DataFrame:
    df = spark.read.table(f"cvm_{fonte}_{demonstracao}_{sufixo}")  # noqa: F821
    if "DT_INI_EXERC" not in df.columns:  # balanços não têm início de período
        df = df.withColumn("DT_INI_EXERC", F.lit(None).cast("string"))
    return (
        _latest_file_version(df)
        .filter(F.col("ORDEM_EXERC") == "ÚLTIMO")
        .select(
            F.lit(fonte.upper()).alias("fonte"),
            F.lit(demonstracao.upper()).alias("demonstracao"),
            F.lit(TIPOS[sufixo]).alias("consolidado"),
            "CNPJ_CIA",
            "CD_CVM",
            "DENOM_CIA",
            "DT_REFER",
            "VERSAO",
            "DT_INI_EXERC",
            "DT_FIM_EXERC",
            "CD_CONTA",
            "DS_CONTA",
            "ST_CONTA_FIXA",
            "VL_CONTA",
            "ESCALA_MOEDA",
            "MOEDA",
            "_versao",
        )
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.cvm_demonstracoes",
    comment=(
        "Demonstrações financeiras da CVM (DFP anual + ITR trimestral): balanço ativo/passivo, DRE e "
        "fluxo de caixa, consolidado e individual. Uma linha por empresa x documento x período x conta; "
        "só a versão mais recente de cada documento; valor em reais."
    ),
    cluster_by=["cnpj", "dt_fim_exerc"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "cnpj IS NOT NULL AND dt_refer IS NOT NULL AND dt_fim_exerc IS NOT NULL AND cd_conta IS NOT NULL",
        "valor_preenchido": "valor IS NOT NULL",
        "periodo_coerente": "dt_ini_exerc IS NULL OR dt_ini_exerc <= dt_fim_exerc",
    }
)
@dp.expect_all(
    {
        "meses_padrao": "meses IS NULL OR meses IN (3, 6, 9, 12)",
        "moeda_real": "moeda = 'REAL'",
        "periodo_ate_referencia": "dt_fim_exerc <= dt_refer",
    }
)
def cvm_demonstracoes() -> DataFrame:
    parts = [_read(f, d, s) for f in FONTES for d in DEMONSTRACOES for s in TIPOS]
    df = reduce(DataFrame.unionByName, parts)

    # Reapresentações: fica a VERSAO mais recente de cada documento.
    doc = Window.partitionBy("fonte", "demonstracao", "consolidado", "CNPJ_CIA", "DT_REFER")
    df = (
        df.withColumn("VERSAO", F.col("VERSAO").cast("int"))
        .withColumn("_max", F.max("VERSAO").over(doc))
        .filter("VERSAO = _max")
        .drop("_max")
        .dropDuplicates()
    )

    dt_ini = F.to_date("DT_INI_EXERC")
    dt_fim = F.to_date("DT_FIM_EXERC")
    por_acao = F.col("CD_CONTA").startswith("3.99")
    escala = F.when((F.col("ESCALA_MOEDA") == "MIL") & ~por_acao, 1000).otherwise(1)
    return df.select(
        "fonte",
        "demonstracao",
        "consolidado",
        F.col("CNPJ_CIA").alias("cnpj"),
        F.col("CD_CVM").cast("int").alias("cd_cvm"),
        F.col("DENOM_CIA").alias("denominacao"),
        F.to_date("DT_REFER").alias("dt_refer"),
        F.col("VERSAO").alias("versao"),
        dt_ini.alias("dt_ini_exerc"),
        dt_fim.alias("dt_fim_exerc"),
        # 3 = trimestre, 6/9/12 = acumulado no ano; nulo nos balanços
        F.when(dt_ini.isNotNull(), F.round(F.months_between(F.date_add(dt_fim, 1), dt_ini)).cast("int")).alias("meses"),
        F.col("CD_CONTA").alias("cd_conta"),
        F.col("DS_CONTA").alias("ds_conta"),
        (F.size(F.split("CD_CONTA", r"\.")) - 1).alias("nivel"),  # 1 = conta de topo (ex.: 3.01)
        (F.col("ST_CONTA_FIXA") == "S").alias("conta_fixa"),
        (F.col("VL_CONTA").cast("decimal(38,10)") * escala).cast("decimal(28,4)").alias("valor"),
        F.col("MOEDA").alias("moeda"),
        F.col("_versao").alias("_versao_arquivo"),
    )
