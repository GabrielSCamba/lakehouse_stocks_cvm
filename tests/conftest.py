"""Configuração do pytest e fixtures de Spark e de dados de teste.

A sessão Spark é criada só quando um teste pede a fixture `spark` (ou `load_fixture`). Testes de
funções puras, como os dos coletores, rodam sem Databricks, sem login e sem rede.

Spark: Databricks Connect (serverless) quando instalado, como no ambiente local (grupo dev); senão,
PySpark local, como no GitHub Actions (precisa de Java). Sem nenhum dos dois, os testes de Spark são pulados.
"""

import csv
import json
import os
import pathlib
import sys

import pytest


def _enable_fallback_compute() -> None:
    """Usa computação serverless quando nenhum cluster foi configurado."""
    from databricks.sdk import WorkspaceClient

    conf = WorkspaceClient().config
    if conf.serverless_compute_id or conf.cluster_id or os.environ.get("SPARK_REMOTE"):
        return
    url = "https://docs.databricks.com/dev-tools/databricks-connect/cluster-config"
    print("no compute specified, falling back to serverless compute", file=sys.stderr)
    print(f"  see {url} for manual configuration", file=sys.stderr)
    os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"


@pytest.fixture(scope="session")
def spark():
    """SparkSession criada na primeira vez que um teste a pede.

    Exemplo:
        def test_uses_spark(spark):
            df = spark.createDataFrame([(1,)], ["x"])
            assert df.count() == 1
    """
    try:
        from databricks.connect import DatabricksSession
    except ImportError:
        return _spark_local()
    _enable_fallback_compute()
    builder = DatabricksSession.builder
    if hasattr(builder, "validateSession"):
        builder = builder.validateSession()
    return builder.getOrCreate()


def _spark_local():
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        pytest.skip("Sem Databricks Connect (grupo dev) nem PySpark")
    return (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


@pytest.fixture()
def load_fixture(spark):
    """Carrega um JSON ou CSV da pasta fixtures/ como DataFrame.

    Exemplo:
        def test_using_fixture(load_fixture):
            data = load_fixture("my_data.json")
            assert data.count() >= 1
    """

    def _loader(filename: str):
        path = pathlib.Path(__file__).parent.parent / "fixtures" / filename
        suffix = path.suffix.lower()
        if suffix == ".json":
            return spark.createDataFrame(json.loads(path.read_text()))
        if suffix == ".csv":
            with path.open(newline="") as f:
                return spark.createDataFrame(list(csv.DictReader(f)))
        raise ValueError(f"Unsupported fixture type for: {filename}")

    return _loader
