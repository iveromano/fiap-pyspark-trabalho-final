# main.py
import logging
from config.config import Config
from spark.spark_session_builder import SparkSessionBuilder
from io.data_reader import DataReader
from io.data_writer import DataWriter
from business.business_logic import BusinessLogic
from orchestration.pipeline import Pipeline

def main():
    # configurações centrais
    config = Config()

    # logging global (opcional ajustar nível)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
    logger = logging.getLogger("main")
    logger.info("Aplicação iniciada")

    # gerenciador de sessão spark
    ss_builder = SparkSessionBuilder(config)
    spark = ss_builder.get_or_create()

    # instanciando dependências
    reader = DataReader(spark, config)
    writer = DataWriter(config)
    logic = BusinessLogic(spark, config)

    # injetando no pipeline (aggregation root)
    pipeline = Pipeline(spark=spark, config=config, reader=reader, writer=writer, logic=logic)

    try:
        pipeline.run()
    except Exception as ex:
        logger.exception("Erro executando pipeline: %s", ex)
    finally:
        ss_builder.stop()
        logger.info("Aplicação finalizada")

if __name__ == "__main__":
    main()
