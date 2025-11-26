# tests/test_business_logic.py
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, DoubleType, TimestampType
from datetime import datetime
from src.config.config import Config
from src.spark.spark_session_builder import SparkSessionBuilder
from src.business.business_logic import BusinessLogic
from pyspark.sql import Row

@pytest.fixture(scope="module")
def spark():
    config = Config()
    ssb = SparkSessionBuilder(config)
    spark = ssb.get_or_create()
    yield spark
    ssb.stop()

def test_generate_report_basic(spark):
    config = Config()
    logic = BusinessLogic(spark, config)

    # criar DataFrames de exemplo com schemas explícitos
    pagamentos_data = [
        Row(payment_id="p1", pedido_id="pedido-1", status=False, fraude=False, forma_pagamento="cartao", valor=100.0, data_pagamento=datetime(2025,1,1)),
        Row(payment_id="p2", pedido_id="pedido-2", status=True, fraude=False, forma_pagamento="boleto", valor=50.0, data_pagamento=datetime(2025,2,1)),
        Row(payment_id="p3", pedido_id="pedido-3", status=False, fraude=True, forma_pagamento="pix", valor=20.0, data_pagamento=datetime(2025,3,1)),
    ]
    pagamentos_df = spark.createDataFrame(pagamentos_data)

    pedidos_data = [
        Row(pedido_id="pedido-1", uf="SP", valor_total=100.0, data_pedido=datetime(2025,1,1), cliente_id="c1"),
        Row(pedido_id="pedido-2", uf="RJ", valor_total=50.0, data_pedido=datetime(2024,2,1), cliente_id="c2"),
        Row(pedido_id="pedido-3", uf="SP", valor_total=20.0, data_pedido=datetime(2025,3,1), cliente_id="c3"),
    ]
    pedidos_df = spark.createDataFrame(pedidos_data)

    result = logic.generate_report(pagamentos_df, pedidos_df)
    rows = result.collect()
    # só deve retornar o pedido-1, pois pago status=False fraude=False e pedido em 2025
    assert len(rows) == 1
    assert rows[0]["id_pedido"] == "pedido-1"
    assert rows[0]["uf"] == "SP"
