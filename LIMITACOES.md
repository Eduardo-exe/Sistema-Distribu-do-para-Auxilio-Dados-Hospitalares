# Limitações Técnicas, Experimentais e Operacionais

1. **Ambiente de Execução:**
   - Os experimentos foram executados em máquina única (12 vCPUs, 15 GiB RAM, NVMe) com microsserviços e RabbitMQ 4.4.0 rodando localmente sobre `127.0.0.1` (sem latência de rede WAN/LAN real entre hosts distintos).
   - Docker/Docker Compose não estavam instalados no host de execução interativa; portanto, o RabbitMQ 4.4.0 foi executado em *user-space* (Erlang/OTP 29.1.2 via `micromamba`) e os microsserviços como processos `uvicorn` independentes. O `docker-compose.yml` completo está fornecido para reprodução em ambientes com Docker.
2. **Persistência:**
   - A implementação local utiliza **SQLite em modo WAL** (com escritor em lote assíncrono no Data Collector) em vez de PostgreSQL/MongoDB distribuídos, visando compatibilidade com o hardware de desenvolvimento (16 GB RAM). Sob múltiplos nós físicos independentes, recomenda-se PostgreSQL (Cataloguer) e MongoDB/TimescaleDB (Data Collector).
3. **Testes de Resistência (Endurance):**
   - Em sessão interativa, a campanha de resistência foi executada com duração controlada (configurável via `--duration`), enquanto execuções de 30 minutos, 1 hora e 3 horas estão suportadas via CLI (`scripts/interscity_cli.py bench-endurance --duration 1800|3600|10800`) mas não foram aguardadas integralmente em tempo real na sessão interativa.
4. **Segurança e LGPD:**
   - A autenticação JWT (`INTERSCITY_AUTH_ENABLED`) vem desabilitada por padrão nos benchmarks para isolar o overhead de mensageria/HTTP; em produção hospitalar deve ser habilitada obrigatoriamente junto com TLS/HTTPS no API Gateway.
   - Todos os dados utilizados são estritamente sintéticos.
