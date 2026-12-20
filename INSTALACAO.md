# Guia de Instalação e Execução Local

## 1. Pré-requisitos

- Python 3.10+ (testado em Python 3.14.10)
- RabbitMQ 4.x (ou Docker + Docker Compose)
- Mínimo recomendado: 4 GB RAM livres e 2 GB de espaço em disco

## 2. Instalação das Dependências Python

```bash
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
```

## 3. Execução via Docker Compose (Ambiente Containerizado Completo)

No **CachyOS / Arch Linux**, instale o Docker sem `k6` (que fica no AUR):

```bash
sudo pacman -S docker docker-compose
sudo systemctl enable --now docker
sudo usermod -aG docker $USER   # reabra o terminal após este comando
```

Em seguida, suba a stack completa:

```bash
docker compose up -d --build
```

Para sincronizar as capacidades hospitalares com uma instância oficial do InterSCity e enviar dados no modo nativo:

```bash
./venv/bin/python -m interscity.bootstrap_official --catalog-url http://localhost:8000/catalog
./venv/bin/python client/csv_sender.py --url http://localhost:8000 --native-interscity --limite 20
```

Serviços expostos:
- **API Gateway:** `http://localhost:8000`
- **Resource Adaptor:** `http://localhost:8001`
- **Resource Cataloguer:** `http://localhost:8002`
- **Data Collector:** `http://localhost:8003`
- **Resource Discoverer:** `http://localhost:8004`
- **Actuator Controller:** `http://localhost:8005`
- **RabbitMQ Management:** `http://localhost:15672` (`guest`/`guest`)
- **Prometheus:** `http://localhost:9090`
- **Grafana:** `http://localhost:3000`

## 4. Execução Local (Sem Docker, via RabbitMQ em User-Space ou Local)

```bash
# Verificar saúde dos serviços
./venv/bin/python scripts/interscity_cli.py health

# Executar testes funcionais e de integração InterSCity
./venv/bin/python scripts/interscity_cli.py test-functional
./venv/bin/python scripts/interscity_cli.py test-integration
```
