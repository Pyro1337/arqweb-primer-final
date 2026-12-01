SHELL := /bin/bash
RES := resultados
COMPOSE := docker compose -p examen-d -f examen/e2e/docker-compose.yml
WORKERS ?= 3
VENV := .venv-e2e

.PHONY: examen-test examen-e2e examen-down certs

# Pruebas unitarias y de contrato de export-svc (Redis real dentro del contenedor, sin red externa)
examen-test:
	mkdir -p $(RES)
	docker build -q -t examen-unit -f examen/Dockerfile.test cna/services/export-svc
	docker run --rm -u $$(id -u):$$(id -g) -e HOME=/tmp -e ARQWEB_REDIS_SERVER=/usr/bin/redis-server \
		-v $(CURDIR):/repo:ro -v $(CURDIR)/$(RES):/out -w /repo/cna/services/export-svc examen-unit \
		python -m pytest -q -p no:cacheprovider -W ignore::DeprecationWarning --junitxml=/out/unit.xml

certs:
	mkdir -p examen/e2e/certs
	test -f examen/e2e/certs/gateway.crt || openssl req -x509 -nodes -newkey rsa:2048 -days 7 \
		-subj "/CN=api.equipo01.arqweb.test" \
		-addext "subjectAltName=DNS:api.equipo01.arqweb.test,DNS:localhost,IP:127.0.0.1" \
		-keyout examen/e2e/certs/gateway.key -out examen/e2e/certs/gateway.crt
	chmod 644 examen/e2e/certs/gateway.key examen/e2e/certs/gateway.crt

# T1-T4 de punta a punta: gateway TLS + export-svc + $(WORKERS) workers + Redis + MinIO + stub de Gitea
examen-e2e: certs
	mkdir -p $(RES)
	$(COMPOSE) up -d --build --wait --scale export-worker=$(WORKERS)
	test -x $(VENV)/bin/python || python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q -r examen/e2e/requirements.txt
	status=0; E2E_WORKERS=$(WORKERS) $(VENV)/bin/python -m pytest -v -p no:cacheprovider examen/e2e \
		--junitxml=$(RES)/e2e.xml || status=$$?; \
	$(COMPOSE) logs --no-color > $(RES)/e2e-logs.txt 2>&1; \
	$(COMPOSE) down -v --remove-orphans; \
	exit $$status

examen-down:
	$(COMPOSE) down -v --remove-orphans
