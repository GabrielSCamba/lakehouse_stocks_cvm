"""Gold: indicadores fundamentalistas por empresa e trimestre.

<catálogo>.gold.indicadores_empresa — uma linha por empresa x fim de trimestre (dt_fim_trimestre).

Origem: silver.cvm_demonstracoes, silver.cvm_composicao_capital, silver.cvm_companhias.

Regras:
- Demonstrativo: o consolidado quando o documento tem; senão o individual (empresas sem controladas).
- Contas: pelo código onde ele é padrão (3.01 receita, 3.03 resultado bruto, 3.05 EBIT, 1 ativo total,
  1.01.01/1.01.02 caixa e aplicações, 2.01.04/2.02.01 empréstimos e financiamentos) e pela descrição onde
  o código muda entre setores (lucro do período: 3.09 em bancos, 3.11 nas demais; patrimônio líquido:
  2.03, 2.05 ou 2.07). Contas repetidas no mesmo documento (erro de origem da CVM) -> max.
- Instituições financeiras (bancos, seguradoras: 3.01 = receitas de intermediação/seguros) têm outro
  plano de contas: margens, EBIT e dívida ficam nulos para elas; lucro, patrimônio e ROE valem.
- Trimestre: o ITR traz o trimestre isolado (meses = 3). O DFP só traz o ano: o 4º trimestre é
  ano (12 meses) - acumulado de 9 meses do ITR do mesmo exercício.
- Últimos 12 meses (_12m): no DFP, o próprio ano; nos demais trimestres, a soma de 4 trimestres
  consecutivos (nulo se faltar algum).
- Ações em circulação (total - tesouraria) vêm da composição do capital da CVM, que existe só a partir
  de 2020 e não informa a unidade: algumas empresas declaram em unidades, outras em milhares. A escala
  é descoberta comparando com as ações implícitas no lucro por ação (lucro da controladora / LPA básico):
  razão perto de 1000 -> estava em milhares. Antes de 2020 (ou sem composição do capital), usa-se a
  própria estimativa lucro / LPA (média ponderada do período, sem separar ON e PN) e acoes_estimadas = true.
- data_disponivel: quando o mercado passa a conhecer o número, pelo prazo legal de entrega
  (ITR: 45 dias após o trimestre; DFP: 90 dias após o exercício). A gold de mercado usa essa data
  para não olhar o futuro.
"""

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)

LUCRO_RE = (
    r"(?i)^lucro.*do per[ií]odo$"  # 'Lucro/Prejuízo (Consolidado) do Período', 'Lucro ou Prejuízo Líquido do Período'
)
CONTROLADORA_RE = r"(?i)^atribu.*controladora"
PL_RE = r"(?i)^patrim[oô]nio l[ií]quido"
MINORITARIOS_RE = r"(?i)n[aã]o.controlador"
FINANCEIRA_RE = r"(?i)intermedia|segurador"
EMPRESTIMOS_RE = r"(?i)^empr[eé]stimos e financiamentos"

FLUXOS = ["receita", "lucro_bruto", "ebit", "lucro_liquido", "lucro_controladora"]


def _valor(cond: Column) -> Column:
    return F.max(F.when(cond, F.col("valor")))


def _demonstracoes() -> DataFrame:
    """Linhas do demonstrativo escolhido (consolidado, se houver) de cada documento."""
    df = spark.read.table(f"{CATALOG}.silver.cvm_demonstracoes")  # noqa: F821
    doc = Window.partitionBy("cnpj", "fonte", "dt_refer")
    return df.withColumn("_tem_con", F.max("consolidado").over(doc)).filter(F.col("consolidado") == F.col("_tem_con"))


def _dre(df: DataFrame) -> DataFrame:
    cd, ds, nivel = F.col("cd_conta"), F.col("ds_conta"), F.col("nivel")
    return (
        df.filter(F.col("demonstracao") == "DRE")
        .groupBy("cnpj", "fonte", "dt_refer", "consolidado", "dt_ini_exerc", "dt_fim_exerc", "meses")
        .agg(
            _valor(cd == "3.01").alias("receita"),
            _valor(cd == "3.03").alias("lucro_bruto"),
            _valor(cd == "3.05").alias("ebit"),
            _valor((nivel == 1) & ds.rlike(LUCRO_RE)).alias("lucro_liquido"),
            _valor((nivel == 2) & ds.rlike(CONTROLADORA_RE)).alias("_controladora"),
            F.max((cd == "3.01") & ds.rlike(FINANCEIRA_RE)).alias("financeira"),
            # LPA básico (R$/ação) da classe com maior valor absoluto (ON, PN, PNA...)
            F.max_by(
                F.when(cd.startswith("3.99.01."), F.col("valor")),
                F.when(cd.startswith("3.99.01."), F.abs("valor")),
            ).alias("lpa_basico"),
        )
        # sem linha "atribuído à controladora" (individual, ou sem minoritários), ou linha preenchida com
        # zero enquanto há lucro (várias empresas fazem isso): é o lucro todo
        .withColumn(
            "lucro_controladora",
            F.when(
                F.col("_controladora").isNull()
                | ((F.col("_controladora") == 0) & (F.coalesce("lucro_liquido", F.lit(0)) != 0)),
                F.col("lucro_liquido"),
            ).otherwise(F.col("_controladora")),
        )
        .drop("_controladora")
    )


def _balanco(df: DataFrame) -> DataFrame:
    cd, ds, nivel, dem = F.col("cd_conta"), F.col("ds_conta"), F.col("nivel"), F.col("demonstracao")
    bal = (
        df.filter(dem.isin("BPA", "BPP"))
        .groupBy("cnpj", "fonte", "dt_refer")
        .agg(
            _valor((dem == "BPA") & (cd == "1")).alias("ativo_total"),
            _valor((dem == "BPA") & (cd == "1.01.01")).alias("_caixa"),
            _valor((dem == "BPA") & (cd == "1.01.02")).alias("_aplicacoes"),
            _valor((dem == "BPP") & (cd == "2.01.04") & ds.rlike(EMPRESTIMOS_RE)).alias("_divida_cp"),
            _valor((dem == "BPP") & (cd == "2.02.01") & ds.rlike(EMPRESTIMOS_RE)).alias("_divida_lp"),
            _valor((dem == "BPP") & (nivel == 1) & ds.rlike(PL_RE)).alias("patrimonio_liquido"),
            _valor((dem == "BPP") & (nivel == 2) & ds.rlike(MINORITARIOS_RE)).alias("_minoritarios"),
        )
    )
    return (
        bal.withColumn("caixa", F.coalesce("_caixa", F.lit(0)) + F.coalesce("_aplicacoes", F.lit(0)))
        .withColumn("divida_bruta", F.coalesce("_divida_cp", F.lit(0)) + F.coalesce("_divida_lp", F.lit(0)))
        .withColumn("patrimonio_controladora", F.col("patrimonio_liquido") - F.coalesce("_minoritarios", F.lit(0)))
        .drop("_caixa", "_aplicacoes", "_divida_cp", "_divida_lp", "_minoritarios")
    )


def _trimestres(dre: DataFrame) -> DataFrame:
    """Uma linha por empresa x fim de trimestre, com os fluxos do trimestre (_tri) e do ano (_ano, só DFP)."""
    itr = dre.filter((F.col("fonte") == "ITR") & (F.col("meses") == 3))
    ytd9 = dre.filter((F.col("fonte") == "ITR") & (F.col("meses") == 9))
    ano = dre.filter((F.col("fonte") == "DFP") & (F.col("meses") == 12))

    itr = itr.select(
        "cnpj", "fonte", "dt_refer", "consolidado", "financeira",
        F.col("dt_fim_exerc").alias("dt_fim_trimestre"),
        *[F.col(c).alias(f"{c}_tri") for c in FLUXOS],
        *[F.lit(None).cast("decimal(28,4)").alias(f"{c}_ano") for c in FLUXOS],
    )  # fmt: skip
    a, y = ano.alias("a"), ytd9.alias("y")
    q4 = a.join(
        y,
        (F.col("a.cnpj") == F.col("y.cnpj"))
        & (F.col("a.consolidado") == F.col("y.consolidado"))
        & (F.col("a.dt_ini_exerc") == F.col("y.dt_ini_exerc")),
        "left",
    ).select(
        "a.cnpj", "a.fonte", "a.dt_refer", "a.consolidado", "a.financeira",
        F.col("a.dt_fim_exerc").alias("dt_fim_trimestre"),
        *[(F.col(f"a.{c}") - F.col(f"y.{c}")).alias(f"{c}_tri") for c in FLUXOS],
        *[F.col(f"a.{c}").alias(f"{c}_ano") for c in FLUXOS],
    )  # fmt: skip
    tri = itr.unionByName(q4)
    # Mudança de exercício social pode gerar ITR e DFP na mesma data: fica o DFP.
    w = Window.partitionBy("cnpj", "dt_fim_trimestre").orderBy(F.col("fonte").asc())  # 'DFP' < 'ITR'
    return tri.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _ultimos_12m(tri: DataFrame) -> DataFrame:
    w = Window.partitionBy("cnpj").orderBy("dt_fim_trimestre").rowsBetween(-3, 0)
    consecutivos = (F.round(F.months_between("dt_fim_trimestre", F.min("dt_fim_trimestre").over(w))) == 9) & (
        F.count("dt_fim_trimestre").over(w) == 4
    )
    for c in FLUXOS:
        soma = F.when(consecutivos & (F.count(f"{c}_tri").over(w) == 4), F.sum(f"{c}_tri").over(w))
        tri = tri.withColumn(f"{c}_12m", F.coalesce(F.col(f"{c}_ano"), soma))
    return tri.drop(*[f"{c}_ano" for c in FLUXOS])


def _acoes_implicitas(dre: DataFrame) -> DataFrame:
    """Ações implícitas no lucro por ação de cada documento: lucro da controladora / LPA básico.

    Usa a linha do documento com maior lucro em valor absoluto (o LPA tem só 2 casas decimais; quanto
    maior o lucro, menor o erro relativo) e só LPA de pelo menos R$ 0,05.
    """
    ok = dre.filter((F.abs("lpa_basico") >= 0.05) & F.col("lucro_controladora").isNotNull())
    w = Window.partitionBy("cnpj", "fonte", "dt_refer").orderBy(F.abs("lucro_controladora").desc())
    return (
        ok.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "cnpj",
            "fonte",
            "dt_refer",
            (F.col("lucro_controladora").cast("double") / F.col("lpa_basico").cast("double")).alias("acoes_implicitas"),
        )
        .filter("acoes_implicitas > 0")
    )


def _acoes(dre: DataFrame) -> DataFrame:
    """Ações em circulação por documento, na escala certa (unidades); estimadas onde a CVM não informa."""
    cc = spark.read.table(f"{CATALOG}.silver.cvm_composicao_capital")  # noqa: F821

    def circ(total: str, tesouraria: str) -> Column:
        return F.col(total) - F.coalesce(F.col(tesouraria), F.lit(0))

    declaradas = cc.select(
        "cnpj",
        "fonte",
        "dt_refer",
        circ("qt_acoes_ordinarias", "qt_tesouraria_ordinarias").alias("on"),
        circ("qt_acoes_preferenciais", "qt_tesouraria_preferenciais").alias("pn"),
        circ("qt_acoes_total", "qt_tesouraria_total").alias("total"),
    ).filter("total > 0")
    df = declaradas.join(_acoes_implicitas(dre), ["cnpj", "fonte", "dt_refer"], "full")

    razao = F.col("acoes_implicitas") / F.col("total")
    fator_doc = F.when(razao.between(300, 3000), 1000).when(razao.between(0.3, 3), 1)
    # Documento sem LPA utilizável (prejuízo perto de zero...): a escala que deixa o número declarado mais
    # perto da mediana de ações implícitas da empresa. Não dá para fixar uma escala por empresa: há empresas
    # que mudam de milhares para unidades de um trimestre para o outro.
    ref = df.groupBy("cnpj").agg(F.percentile_approx("acoes_implicitas", 0.5).alias("_ref"))
    dist_1 = F.abs(F.log10(F.col("total") / F.col("_ref")))
    dist_1000 = F.abs(F.log10(F.col("total") * 1000 / F.col("_ref")))
    fator_ref = F.when(F.col("_ref") > 0, F.when(dist_1000 < dist_1, 1000).otherwise(1))
    df = df.join(ref, "cnpj", "left").withColumn("_fator", F.coalesce(fator_doc, fator_ref, F.lit(1)).cast("bigint"))
    estimadas = F.col("total").isNull()
    return df.select(
        "cnpj",
        "fonte",
        "dt_refer",
        (F.col("on") * F.col("_fator")).alias("acoes_on_circulacao"),
        (F.col("pn") * F.col("_fator")).alias("acoes_pn_circulacao"),
        F.when(estimadas, F.round("acoes_implicitas").cast("bigint"))
        .otherwise(F.col("total") * F.col("_fator"))
        .alias("acoes_circulacao"),
        estimadas.alias("acoes_estimadas"),
    )


def _razao(num: str, den: str) -> Column:
    """num / den em double; nulo quando o denominador é zero, nulo ou negativo (ex.: PL negativo)."""
    return F.when(F.col(den) > 0, F.col(num).cast("double") / F.col(den).cast("double"))


@dp.materialized_view(
    name=f"{CATALOG}.gold.indicadores_empresa",
    comment=(
        "Indicadores fundamentalistas por empresa e trimestre: receita, lucro bruto, EBIT e lucro (trimestre e "
        "últimos 12 meses), caixa, dívida, patrimônio, ações em circulação, margens, ROE, LPA e VPA. "
        "data_disponivel = fim do trimestre + prazo legal de entrega (ITR 45 dias, DFP 90 dias)."
    ),
    cluster_by=["cnpj", "dt_fim_trimestre"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "cnpj IS NOT NULL AND dt_fim_trimestre IS NOT NULL",
        "divulgado_apos_trimestre": "data_disponivel > dt_fim_trimestre",
    }
)
@dp.expect_all(
    {
        "acoes_positivas": "acoes_circulacao IS NULL OR acoes_circulacao > 0",
        "ativo_nao_negativo": "ativo_total IS NULL OR ativo_total >= 0",
        "margem_liquida_plausivel": "margem_liquida_12m IS NULL OR margem_liquida_12m BETWEEN -10 AND 10",
        "roe_plausivel": "roe_12m IS NULL OR roe_12m BETWEEN -5 AND 5",
    }
)
def indicadores_empresa() -> DataFrame:
    dem = _demonstracoes()
    dre = _dre(dem)
    tri = _ultimos_12m(_trimestres(dre))
    cia = spark.read.table(f"{CATALOG}.silver.cvm_companhias").select(  # noqa: F821
        "cnpj", F.coalesce("nome_comercial", "razao_social").alias("empresa"), "setor", "segmento_listagem",
        "tickers", "listada_b3",
    )  # fmt: skip

    df = (
        tri.join(_balanco(dem), ["cnpj", "fonte", "dt_refer"], "left")
        .join(_acoes(dre), ["cnpj", "fonte", "dt_refer"], "left")
        .join(cia, "cnpj", "left")
        .withColumn("financeira", F.coalesce("financeira", F.lit(False)))
        .withColumn(
            "data_disponivel",
            F.date_add("dt_fim_trimestre", F.when(F.col("fonte") == "DFP", 90).otherwise(45)),
        )
    )

    # Para instituições financeiras, conceitos de empresa não financeira não se aplicam.
    nao_fin = ~F.col("financeira")
    for c in ["lucro_bruto_tri", "lucro_bruto_12m", "ebit_tri", "ebit_12m", "caixa", "divida_bruta"]:
        df = df.withColumn(c, F.when(nao_fin, F.col(c)))
    df = df.withColumn("divida_liquida", F.col("divida_bruta") - F.col("caixa"))

    return df.select(
        "cnpj", "empresa", "setor", "segmento_listagem", "tickers", "listada_b3", "financeira",
        "dt_fim_trimestre", "fonte", "consolidado", "data_disponivel",
        "receita_tri", "lucro_bruto_tri", "ebit_tri", "lucro_liquido_tri", "lucro_controladora_tri",
        "receita_12m", "lucro_bruto_12m", "ebit_12m", "lucro_liquido_12m", "lucro_controladora_12m",
        "ativo_total", "caixa", "divida_bruta", "divida_liquida", "patrimonio_liquido", "patrimonio_controladora",
        "acoes_on_circulacao", "acoes_pn_circulacao", "acoes_circulacao", "acoes_estimadas",
        F.when(nao_fin, _razao("lucro_bruto_12m", "receita_12m")).alias("margem_bruta_12m"),
        F.when(nao_fin, _razao("ebit_12m", "receita_12m")).alias("margem_ebit_12m"),
        F.when(nao_fin, _razao("lucro_liquido_12m", "receita_12m")).alias("margem_liquida_12m"),
        _razao("lucro_controladora_12m", "patrimonio_controladora").alias("roe_12m"),
        _razao("divida_liquida", "patrimonio_controladora").alias("divida_liquida_pl"),
        _razao("lucro_controladora_12m", "acoes_circulacao").alias("lpa_12m"),
        _razao("patrimonio_controladora", "acoes_circulacao").alias("vpa"),
    )  # fmt: skip
