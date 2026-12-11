"""Regras da silver: funções puras sobre DataFrames (sem ler tabelas), testadas em tests/.

Os arquivos de silver/ leem as tabelas da bronze e chamam estas funções; as regras estão descritas lá.
"""

from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

TIPOS = {"con": True, "ind": False}  # sufixo das tabelas da CVM -> consolidado?
EQUITY_TYPES = ["Ações Ordinárias", "Ações Preferenciais", "Units"]
B3_TICKER = r"^[A-Z]{4}[0-9]{1,2}$"


def ultima_republicacao(df: DataFrame, por: str | None = "_ano") -> DataFrame:
    """Só as linhas da republicação mais recente do arquivo (_versao) de cada ano (ou do arquivo todo)."""
    w = Window.partitionBy(por) if por else Window.partitionBy()
    return df.withColumn("_max_versao", F.max("_versao").over(w)).filter("_versao = _max_versao").drop("_max_versao")


# --- cvm_demonstracoes ---------------------------------------------------------------------------------


def demonstracao(df: DataFrame, fonte: str, demonstracao: str, sufixo: str) -> DataFrame:
    """Uma tabela bronze de demonstração (ex.: cvm_itr_dre_con): última republicação, só o período do documento."""
    if "DT_INI_EXERC" not in df.columns:  # balanços não têm início de período
        df = df.withColumn("DT_INI_EXERC", F.lit(None).cast("string"))
    return (
        ultima_republicacao(df)
        .filter(F.col("ORDEM_EXERC") == "ÚLTIMO")
        .select(
            F.lit(fonte.upper()).alias("fonte"),
            F.lit(demonstracao.upper()).alias("demonstracao"),
            F.lit(TIPOS[sufixo]).alias("consolidado"),
            "CNPJ_CIA", "CD_CVM", "DENOM_CIA", "DT_REFER", "VERSAO", "DT_INI_EXERC", "DT_FIM_EXERC",
            "CD_CONTA", "DS_CONTA", "ST_CONTA_FIXA", "VL_CONTA", "ESCALA_MOEDA", "MOEDA", "_versao",
        )
    )  # fmt: skip


def cvm_demonstracoes(partes: list[DataFrame]) -> DataFrame:
    """partes: saídas de demonstracao(), uma por tabela bronze."""
    df = reduce(lambda a, b: a.unionByName(b), partes)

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


# --- cvm_composicao_capital ----------------------------------------------------------------------------


def cvm_composicao_capital(dfp: DataFrame, itr: DataFrame) -> DataFrame:
    """dfp, itr: bronze cvm_dfp_composicao_capital e cvm_itr_composicao_capital."""
    partes = [ultima_republicacao(df).withColumn("fonte", F.lit(f)) for f, df in [("DFP", dfp), ("ITR", itr)]]
    df = reduce(lambda a, b: a.unionByName(b), partes)
    doc = Window.partitionBy("fonte", "CNPJ_CIA", "DT_REFER").orderBy(F.col("VERSAO").cast("int").desc())
    df = df.withColumn("_rn", F.row_number().over(doc)).filter("_rn = 1")

    def qt(col: str) -> Column:
        return F.col(col).cast("decimal(20,0)").cast("bigint")

    return df.select(
        "fonte",
        F.col("CNPJ_CIA").alias("cnpj"),
        F.col("DENOM_CIA").alias("denominacao"),
        F.to_date("DT_REFER").alias("dt_refer"),
        F.col("VERSAO").cast("int").alias("versao"),
        qt("QT_ACAO_ORDIN_CAP_INTEGR").alias("qt_acoes_ordinarias"),
        qt("QT_ACAO_PREF_CAP_INTEGR").alias("qt_acoes_preferenciais"),
        qt("QT_ACAO_TOTAL_CAP_INTEGR").alias("qt_acoes_total"),
        qt("QT_ACAO_ORDIN_TESOURO").alias("qt_tesouraria_ordinarias"),
        qt("QT_ACAO_PREF_TESOURO").alias("qt_tesouraria_preferenciais"),
        qt("QT_ACAO_TOTAL_TESOURO").alias("qt_tesouraria_total"),
        F.col("_versao").alias("_versao_arquivo"),
    )


# --- cotacoes_diarias ----------------------------------------------------------------------------------


def cotacoes_diarias(precos: DataFrame) -> DataFrame:
    """precos: bronze yfinance_prices_1d (todas as coletas). Fica a coleta mais recente de cada ticker x dia."""
    df = precos.withColumn("coletado_em", F.to_timestamp("collected_at"))
    w = Window.partitionBy("ticker", "date").orderBy(F.col("coletado_em").desc(), F.col("_arquivo").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "ticker",
            F.to_date("date").alias("data"),
            F.col("open").alias("abertura"),
            F.col("high").alias("maxima"),
            F.col("low").alias("minima"),
            F.col("close").alias("fechamento"),
            F.col("adj_close").alias("fechamento_ajustado"),
            "volume",
            F.coalesce("dividends", F.lit(0.0)).alias("dividendos"),
            F.coalesce("stock_splits", F.lit(0.0)).alias("desdobramento"),
            "coletado_em",
        )
    )


# --- cvm_companhias ------------------------------------------------------------------------------------


def ultimo_documento_fca(df: DataFrame) -> DataFrame:
    """Só as linhas do documento FCA mais recente de cada companhia (data de referência, depois versão)."""
    df = ultima_republicacao(df).withColumn("_versao_doc", F.col("Versao").cast("int"))
    w = Window.partitionBy("CNPJ_Companhia")
    return (
        df.withColumn("_max_ref", F.max("Data_Referencia").over(w))
        .filter("Data_Referencia = _max_ref")
        .withColumn("_max_doc", F.max("_versao_doc").over(w))
        .filter("_versao_doc = _max_doc")
    )


def cadastro(cad: DataFrame) -> DataFrame:
    """Um registro por CNPJ: o ativo e, entre eles, o mais recente (última republicação do arquivo)."""
    cad = ultima_republicacao(cad, por=None)
    w = Window.partitionBy("CNPJ_CIA").orderBy(
        (F.col("SIT") == "ATIVO").desc(), F.col("DT_REG").desc(), F.col("DT_INI_SIT").desc()
    )
    return cad.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")


def fca_geral(geral: DataFrame) -> DataFrame:
    df = ultimo_documento_fca(geral)
    return df.dropDuplicates(["CNPJ_Companhia"]).select(
        F.col("CNPJ_Companhia").alias("cnpj"),
        F.col("Descricao_Atividade").alias("descricao_atividade"),
        F.col("Pagina_Web").alias("pagina_web"),
    )


def tickers(valores_mobiliarios: DataFrame) -> DataFrame:
    """Tickers ativos na B3 por companhia, com a mesma regra do coletor de cotações."""
    vm = ultimo_documento_fca(valores_mobiliarios)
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


def cvm_companhias(cad: DataFrame, geral: DataFrame, valores_mobiliarios: DataFrame) -> DataFrame:
    """cad, geral, valores_mobiliarios: bronze cvm_cad_cad_cia_aberta, cvm_fca_geral, cvm_fca_valor_mobiliario."""

    def dt(col: str) -> Column:
        return F.to_date(F.nullif(F.col(col), F.lit("")))

    base = cadastro(cad).select(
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
    return (
        base.join(fca_geral(geral), "cnpj", "left")
        .join(tickers(valores_mobiliarios), "cnpj", "left")
        .withColumn("tickers", F.coalesce("tickers", F.array().cast("array<string>")))
        .withColumn("listada_b3", (F.size("tickers") > 0) & (F.col("situacao") != "CANCELADA"))
    )
