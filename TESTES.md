# Suíte de Testes Automatizados

## 1. Categorias de Testes

1. **Testes Funcionais e Domínio Hospitalar (`tests/test_marco1.py`, `test_marco2.py`, `test_marco3.py`):**
   - Leitura dos datasets sintéticos (`data/dataset.csv`, `dataset_medico_*.csv`), conversão CSV -> `DadosPaciente`, validação Pydantic e persistência SQLite.
2. **Testes de Integração InterSCity + RabbitMQ (`tests/test_interscity_core.py`):**
   - `test_catalog_capabilities_and_resources`: valida catálogo de capacidades hospitalares, registro de recursos via Resource Adaptor e consulta no Resource Cataloguer.
   - `test_data_stream_end_to_end_and_discovery`: valida ingestão via Adaptor -> exchange `data_stream` (RabbitMQ) -> Data Collector -> Resource Discoverer com filtro `frequencia_cardiaca.gte=100`.
   - `test_hospital_compatibility_dados_and_actuator`: valida compatibilidade `POST /dados` / `GET /dados/{id}` e fluxo completo de atuador (`POST /actuator/commands` -> `resource.actuate.create` -> `resource.actuate.status` -> `processed`).
3. **Testes de Observabilidade (`tests/test_visualizacao.py`, `tests/test_multi_medicos_consulta.py`):**
   - Endpoints do painel de monitoramento e datasets multi-médicos.

## 2. Execução

```bash
./venv/bin/python scripts/interscity_cli.py test-functional
./venv/bin/python scripts/interscity_cli.py test-integration
```
