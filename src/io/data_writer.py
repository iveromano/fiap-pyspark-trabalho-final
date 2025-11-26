# src/io/data_writer.py
from pyspark.sql import DataFrame
from src.config.config import Config

class DataWriter:
    def __init__(self, config: Config):
        self.config = config

    def write_parquet(self, df: DataFrame, mode: str = "overwrite"):
        output = self.config.parquet_output_path
        # Garantir que a pasta pai exista pode ser gerenciado pelo Spark
        df.write.mode(mode).parquet(output)
