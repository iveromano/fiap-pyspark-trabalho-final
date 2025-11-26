# src/business/business_logic.py
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, year
from typing import Tuple
from src.config.config import Config

logger = logging.getLogger("business_logic")
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class BusinessLogic:
    """
    Lógica do negócio:
    - filtrar pagamentos (status=false e fraude=false)
    - filtrar pedidos do ano de 2025
    - join seguro entre pagamentos e pedidos
    - projetar colunas finais sem ambiguidade
    """
    def __init__(self, spark: SparkSession, config: Config):
        self.spark = spark
        self.config = config

    def generate_report(self, pagamentos_df: DataFrame, pedidos_df: DataFrame) -> DataFrame:
        try:
            logger.info("Iniciando geração do relatório")

            # Filtrar pagamentos
            pagos_filtrados = pagamentos_df.filter(
                (col("status") == False) & (col("fraude") == False)
            )

            # Filtrar pedidos de 2025
            pedidos_2025 = pedidos_df.filter(
                year(col("data_pedido")) == 2025
            )

            logger.info("Realizando join entre pagamentos e pedidos")

            # Renomear chave antes de juntar para evitar ambiguidade
            pagos = pagos_filtrados.withColumnRenamed("pedido_id", "pedido_id_pagamento")
            pedidos = pedidos_2025.withColumnRenamed("pedido_id", "pedido_id_pedido")

            joined = pagos.join(
                pedidos,
                pagos.pedido_id_pagamento == pedidos.pedido_id_pedido,
                "inner"
            )

            # Selecionar colunas finais (sem ambiguidade)
            result = (
                joined.select(
                    col("pedido_id_pagamento").alias("id_pedido"),
                    col("uf"),
                    col("forma_pagamento"),
                    col("valor_total"),
                    col("data_pedido"),
                )
                .orderBy("uf", "forma_pagamento", "data_pedido")
            )

            logger.info("Relatório gerado com sucesso")
            return result

        except Exception as e:
            logger.exception("Erro durante a geração do relatório: %s", e)
            raise
