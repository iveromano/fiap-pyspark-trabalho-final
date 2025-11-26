# src/io/data_reader.py
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, BooleanType, TimestampType
)
from typing import Tuple
from src.config.config import Config
import os

class DataReader:
    def __init__(self, spark: SparkSession, config: Config):
        self.spark = spark
        self.config = config

    def _pagamentos_schema(self) -> StructType:
        # Schema baseado no dataset expectations 
        return StructType([
            StructField("payment_id", StringType(), True),
            StructField("pedido_id", StringType(), True),
            StructField("status", BooleanType(), True),       # status true/false
            StructField("fraude", BooleanType(), True),       # fraude true/false
            StructField("forma_pagamento", StringType(), True),
            StructField("valor", DoubleType(), True),
            StructField("data_pagamento", TimestampType(), True),
        ])

    def _pedidos_schema(self) -> StructType:
        return StructType([
            StructField("pedido_id", StringType(), True),
            StructField("uf", StringType(), True),
            StructField("valor_total", DoubleType(), True),
            StructField("data_pedido", TimestampType(), True),
            StructField("cliente_id", StringType(), True),
            
        ])

    def read_pagamentos(self):
        path = self.config.pagamentos_path
        # Suporta diretórios com vários arquivos JSON ou um único arquivo
        # Assume-se que cada arquivo contenha objetos JSON
        schema = self._pagamentos_schema()
        # encontrar arquivos
        if os.path.isdir(path):
            files = os.path.join(path, "*.json")
        else:
            files = path
        df = self.spark.read.schema(schema).option("multiLine", str(self.config.json_multiline).lower()).json(files)
        return df

    def read_pedidos(self):
        path = self.config.pedidos_path
        schema = self._pedidos_schema()
        # O caminho CSV pode conter vários arquivos
        if os.path.isdir(path):
            files = os.path.join(path, "*.csv")
        else:
            files = path
        df = (
            self.spark.read
            .schema(schema)
            .option("header", str(self.config.csv_header).lower())
            .option("sep", self.config.csv_sep)
            .csv(files)
        )
        return df
