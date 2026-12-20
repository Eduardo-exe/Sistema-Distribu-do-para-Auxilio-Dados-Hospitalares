#!/usr/bin/env bash
set -euo pipefail

mkdir -p infra/tls
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout infra/tls/gateway.key \
  -out infra/tls/gateway.crt \
  -days 365 \
  -subj "/CN=interscity-hospital.local/O=UFMA-SD"
echo "Certificados TLS gerados em infra/tls/gateway.crt e infra/tls/gateway.key"
