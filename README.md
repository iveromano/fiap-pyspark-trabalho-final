# FIAP - Pyspark - Trabalho Final

## Estrutura
- `src/` - código fonte do projeto
  - `config/` - classes de configuração
  - `spark/` - gerenciador de sessão Spark
  - `io/` - leitores e gravadores
  - `business/` - lógica de negócio
  - `orchestration/` - pipeline
- `data/` - datasets clonados (repos do professor)
- `tests/` - testes unitários

## Execução local (Cloud9)
1. Instale dependências:
   ```bash
   python3 -m pip install -r requirements.txt