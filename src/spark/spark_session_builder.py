# src/spark/spark_session_builder.py
from pyspark.sql import SparkSession
from typing import Optional
from src.config.config import Config

class SparkSessionBuilder:
    def __init__(self, config: Config):
        self.config = config
        self._spark: Optional[SparkSession] = None

    def get_or_create(self) -> SparkSession:
        if self._spark is None:
            self._spark = (
                SparkSession.builder
                .appName(self.config.app_name)
                .master(self.config.spark_master)
               
                .config("spark.sql.parquet.writeLegacyFormat", "true")
                .getOrCreate()
            )
        return self._spark

    def stop(self):
        if self._spark:
            self._spark.stop()
            self._spark = None
