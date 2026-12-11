"""Silver: uma linha por companhia aberta, com cadastro, atividade, segmento de listagem e tickers.

<catálogo>.silver.cvm_companhias — chave: cnpj.

Origem:
- cadastro (cvm_cad_cad_cia_aberta): versão mais recente do arquivo. Um CNPJ pode aparecer mais de
  uma vez (registros repetidos ou antigos); fica o registro ativo e, entre eles, o mais recente.
- FCA geral (cvm_fca_geral): descrição da atividade e site, do documento mais recente da companhia.
- FCA valores mobiliários (cvm_fca_valor_mobiliario): tickers ativos na B3, com a mesma regra do
  coletor de cotações (src/lakehouse_stocks_cvm/ingestion/tickers.py): documento mais recente da
  companhia, Mercado = Bolsa, sem data de fim de negociação, ações ordinárias/preferenciais/units e
  código no padrão B3 (4 letras + 1 ou 2 dígitos).

tickers vem do último FCA da companhia, mesmo que ela já tenha sido cancelada (serve para ligar
cotações antigas à empresa). listada_b3 só é verdadeiro para companhias com tickers e não canceladas.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)

EQUITY_TYPES = ["Ações Ordinárias", "Ações Preferenciais", "Units"]
B3_TICKER = r"^[A-Z]{4}[0-9]{1,2}$"


def _latest_file_version(df: DataFrame, by: str | None = "_ano") -> DataFrame:
    w = Window.partitionBy(by) if by else Window.partitionBy()
    return df.withColumn("_max_versao", F.max("_versao").over(w)).filter("_versao = _max_versao").drop("_max_versao")


def _latest_fca_document(df: DataFrame) -> DataFrame:
    """Só as linhas do documento FCA mais recente de cada companhia (data de referência, depois versão)."""
    df = _latest_file_version(df).withColumn("_versao_doc", F.col("Versao").cast("int"))
    w = Window.partitionBy("CNPJ_Companhia")
    return (
        df.withColumn("_max_ref", F.max("Data_Referencia").over(w))
        .filter("Data_Referencia = _max_ref")
        .withColumn("_max_doc", F.max("_versao_doc").over(w))
        .filter("_versao_doc = _max_doc")
    )


def _cadastro() -> DataFrame:
    cad = _latest_file_version(spark.read.table("cvm_cad_cad_cia_aberta"), by=None)  # noqa: F821
    w = Window.partitionBy("CNPJ_CIA").orderBy(
        (F.col("SIT") == "ATIVO").desc(), F.col("DT_REG").desc(), F.col("DT_INI_SIT").desc()
    )
    return cad.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")


def _fca_geral() -> DataFrame:
    df = _latest_fca_document(spark.read.table("cvm_fca_geral"))  # noqa: F821
    return df.dropDuplicates(["CNPJ_Companhia"]).select(
        F.col("CNPJ_Companhia").alias("cnpj"),
        F.col("Descricao_Atividade").alias("descricao_atividade"),
        F.col("Pagina_Web").alias("pagina_web"),
        F.col("Data_Referencia").alias("_dt_ref_fca"),
    )


def _tickers() -> DataFrame:
    vm = _latest_fca_document(spark.read.table("cvm_fca_valor_mobiliario"))  # noqa: F821
    code = F.upper(F.trim("Codigo_Negociacao"))
    ativos = vm.filter(
        (F.col("Mercado") == "Bolsa")
        & (F.coalesce(F.trim("Data_Fim_Negociacao"), F.lit("")) == "")
        & F.col("Valor_Mobiliario").isin(EQUITY_TYPES)
        & code.rlike(B3_TICKER)
    ).withColumn("ticker", code)
    return ativos.groupBy(F.col("CNPJ_Companhia").alias("cnpj")).agg(
        F.array_sort(F.collect_set("ticker")).alias("tickers"),
        # segmento de listagem da B3 (Novo Mercado, Nível 1/2, Básico...)
        F.max(F.nullif(F.trim("Segmento"), F.lit(""))).alias("segmento_listagem"),
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.cvm_companhias",
    comment=(
        "Companhias abertas registradas na CVM: cadastro (situação, setor, controle acionário, auditor), "
        "atividade, segmento de listagem e tickers ativos na B3. Uma linha por CNPJ."
    ),
)
@dp.expect_all_or_fail(
    {
        "cnpj_formatado": "cnpj RLIKE '^[0-9]{2}[.][0-9]{3}[.][0-9]{3}/[0-9]{4}-[0-9]{2}$'",
        "listada_tem_ticker": "NOT listada_b3 OR size(tickers) > 0",
    }
)
@dp.expect_all(
    {
        "situacao_preenchida": "situacao IS NOT NULL",
    }
)
def cvm_companhias() -> DataFrame:
    cad = _cadastro()

    def dt(col: str):
        return F.to_date(F.nullif(F.col(col), F.lit("")))

    base = cad.select(
        F.col("CNPJ_CIA").alias("cnpj"),
        F.col("CD_CVM").cast("int").alias("cd_cvm"),
        F.col("DENOM_SOCIAL").alias("razao_social"),
        # Alguns cadastros trazem "--", "." ou "-" no lugar do nome comercial: vira nulo.
        F.when(F.col("DENOM_COMERC").rlike("[A-Za-z0-9]"), F.col("DENOM_COMERC")).alias("nome_comercial"),
        F.col("SIT").alias("situacao"),
        dt("DT_REG").alias("dt_registro"),
        dt("DT_CANCEL").alias("dt_cancelamento"),
        F.col("MOTIVO_CANCEL").alias("motivo_cancelamento"),
        F.col("SETOR_ATIV").alias("setor"),
        F.col("TP_MERC").alias("tipo_mercado"),
        F.col("CATEG_REG").alias("categoria_registro"),
        F.col("SIT_EMISSOR").alias("situacao_emissor"),
        F.col("CONTROLE_ACIONARIO").alias("controle_acionario"),
        F.col("UF").alias("uf"),
        F.col("MUN").alias("municipio"),
        F.col("AUDITOR").alias("auditor"),
        F.col("_versao").alias("_versao_cadastro"),
    )
    tickers = _tickers()
    return (
        base.join(_fca_geral(), "cnpj", "left")
        .join(tickers, "cnpj", "left")
        .withColumn("tickers", F.coalesce("tickers", F.array().cast("array<string>")))
        .withColumn("listada_b3", (F.size("tickers") > 0) & (F.col("situacao") != "CANCELADA"))
        .drop("_dt_ref_fca")
    )
