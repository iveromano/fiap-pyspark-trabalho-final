# src/orchestration/pipeline.py
import logging
from pyspark.sql import SparkSession
from src.config.config import Config
from src.io.data_reader import DataReader
from src.io.data_writer import DataWriter
from src.business.business_logic import BusinessLogic

logger = logging.getLogger("pipeline")

class Pipeline:
    def __init__(self,
                 spark: SparkSession,
                 config: Config,
                 reader: DataReader,
                 writer: DataWriter,
                 logic: BusinessLogic):
        self.spark = spark
        self.config = config
        self.reader = reader
        self.writer = writer
        self.logic = logic

    def run(self):
        logger.info("Pipeline iniciada")
        # leitura
        pagamentos_df = self.reader.read_pagamentos()
        logger.info("Pagamentos lidos: %d", pagamentos_df.count())
        pedidos_df = self.reader.read_pedidos()
        logger.info("Pedidos lidos: %d", pedidos_df.count())

        # processa
        result_df = self.logic.generate_report(pagamentos_df, pedidos_df)

        # escreve parquet
        logger.info("Gravando parquet em %s", self.config.parquet_output_path)
        self.writer.write_parquet(result_df)
        logger.info("Pipeline finalizada com sucesso")
