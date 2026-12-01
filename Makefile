# Atajos sobre docker compose. En Windows sin make, usar el comando de la derecha de cada regla.
#
# PROFILE=cloud corre cualquier regla contra AstraDB (D17): toma ASTRA_DB_TOKEN del .env y el bundle
# de la raíz del repo. Ej.: `make pipeline PROFILE=cloud`, `make idempotency PROFILE=cloud`.
COMPOSE = docker compose
RUN     = $(COMPOSE) run --rm $(if $(PROFILE),-e PIPELINE_PROFILE=$(PROFILE),) spark

.DEFAULT_GOAL := help
.PHONY: help up down reset check check-astra colab-emu idempotency stream-demo test pipeline clean bronze quality silver gold serving queries shell cqlsh logs

help:  ## Lista los comandos
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'

up:  ## Construye la imagen, levanta Cassandra, aplica el esquema y abre Jupyter (localhost:8888)
	$(COMPOSE) up -d --build

idempotency:  ## Prueba de idempotencia O6 (3 corridas); PROFILE=cloud para AstraDB
	$(RUN) python -m src.idempotency

stream-demo:  ## Demo de near real-time (O7, D18): dos llegadas con trigger de 10 s; salida en evidence/final/streaming
	$(COMPOSE) run --rm --no-deps spark python infra/stream_demo.py

check-astra:  ## Verifica escritura, lectura y TRUNCATE en AstraDB; salida en evidence/final/cloud
	@mkdir -p evidence/final/cloud
	set -o pipefail; $(RUN) python infra/check_astra.py | grep -v '^:: loading' | tee evidence/final/cloud/check_astra.txt

colab-emu:  ## Corre 02_pipeline.ipynb en un emulador de Colab (Python 3.12) contra AstraDB; evidencia en evidence/final/cloud (D22)
	docker build -q -t cloud-analytics-colab-emu infra/colab
	docker run --rm --env-file .env \
		-e PIPELINE_PROFILE=cloud -e PYTHONPATH=/content/big-data \
		-e ASTRA_BUNDLE_PATH=/content/secure-connect-cloud-analytics.zip \
		-v "$(CURDIR)":/repo:ro \
		-v "$(CURDIR)/secure-connect-cloud-analytics.zip":/content/secure-connect-cloud-analytics.zip:ro \
		-v "$(CURDIR)/evidence/final/cloud":/out \
		-v colab-emu-ivy:/root/.ivy2 \
		cloud-analytics-colab-emu bash /repo/infra/colab/run.sh

check:  ## Verifica versiones y escritura, lectura y TRUNCATE en Cassandra
	$(RUN) python infra/check_env.py

test:  ## Corre pytest dentro del contenedor
	$(RUN) pytest

pipeline:  ## Corre el pipeline completo: Bronze → calidad → Silver → Gold → Serving
	$(RUN) python -m src.pipeline

clean:  ## Borra juntas las zonas generadas del lake y los checkpoints (D13); Landing no se toca
	$(RUN) python -m src.pipeline --clean-only

bronze:  ## Corre Bronze: maestros batch y stream de eventos
	$(RUN) python -m src.ingest.batch_masters
	$(RUN) python -m src.ingest.stream_events

quality:  ## Reglas de calidad sobre Bronze y sandbox de fixtures (D20); evidencia en evidence/final/
	$(RUN) python -m src.quality.events
	$(RUN) python -m src.quality.sandbox

silver:  ## Corre Silver: dimensiones, calidad, eventos conformados y features diarias
	$(RUN) python -m src.silver.run

gold:  ## Corre Gold: los 5 marts y anomalías MAD; evidencia en evidence/final/gold
	$(RUN) python -m src.gold.run

serving:  ## Carga Gold en Cassandra (upsert + TRUNCATE del Top-N) y corre P1–P5; evidencia en evidence/final/serving
	$(RUN) python -m src.serving.load_cassandra

queries:  ## Corre 03_queries.cql con cqlsh y con el driver; salida en evidence/final/serving
	@mkdir -p evidence/final/serving
	$(COMPOSE) run --rm --no-deps -T --entrypoint cqlsh cassandra-init cassandra 9042 -f /cql/03_queries.cql \
		> evidence/final/serving/cqlsh_queries.txt
	$(RUN) python -m src.serving.queries

shell:  ## Abre una terminal en el contenedor de Spark
	$(RUN) bash

cqlsh:  ## Abre cqlsh contra la Cassandra local
	$(COMPOSE) exec cassandra cqlsh

logs:  ## Sigue los logs de todos los servicios
	$(COMPOSE) logs -f

down:  ## Detiene los contenedores (conserva los datos de Cassandra)
	$(COMPOSE) down

reset:  ## Detiene todo y borra los datos de Cassandra
	$(COMPOSE) down -v
