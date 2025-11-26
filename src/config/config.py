# src/config/config.py
from dataclasses import dataclass

@dataclass
class Config:
    app_name: str = "fiap_pyspark_trabalho_final"
    spark_master: str = "local[*]"
    parquet_output_path: str = "data/output/relatorio_pedidos.parquet"
    pagamentos_path: str = "data/dataset-json-pagamentos/data/pagamentos"
    pedidos_path: str = "data/datasets-csv-pedidos/data/pedidos"
    # CSV/JSON options
    csv_header: bool = True
    csv_sep: str = ","
    json_multiline: bool = False
