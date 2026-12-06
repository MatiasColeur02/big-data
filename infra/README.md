# infra/

Entorno local completo con Docker Compose (D17). Lo único que hay que instalar es
**Docker Desktop** (o Docker Engine + Compose v2): Python, Java, PySpark y Cassandra vienen en
los contenedores, con las versiones fijas.

| Servicio | Imagen | Qué hace |
|---|---|---|
| `cassandra` | `cassandra:4.1.12` | Serving. Puerto `127.0.0.1:9042`. Datos en el volumen `cassandra_data` |
| `cassandra-init` | `cassandra:4.1.12` | Cuando Cassandra está sana, aplica `src/serving/cql/01_keyspace.cql` y `02_tables.cql`, y termina |
| `spark` | `cloud-analytics-spark:3.5.9` (de `infra/spark/Dockerfile`) | Python 3.11 + Java 17 + PySpark 3.5.9 + `spark-cassandra-connector` 3.5.1. Corre JupyterLab y sirve para comandos sueltos |

El repo se monta en `/workspace` dentro de `spark`: los cambios en el código se ven al instante y
las zonas que genera el pipeline quedan en `data/datalake/` del repo (ignoradas por git).

## Uso

| Acción | Con `make` | Sin `make` (Windows) |
|---|---|---|
| Levantar todo y abrir Jupyter en <http://localhost:8888> | `make up` | `docker compose up -d --build` |
| Verificar el entorno | `make check` | `docker compose run --rm spark python infra/check_env.py` |
| Correr los tests | `make test` | `docker compose run --rm spark pytest` |
| Pipeline completo: Bronze → calidad → Silver → Gold → Serving | `make pipeline` | `docker compose run --rm spark python -m src.pipeline` (`--clean` para empezar de cero) |
| Borrar las zonas generadas y los checkpoints juntos (D13) | `make clean` | `docker compose run --rm spark python -m src.pipeline --clean-only` |
| Cargar Bronze (maestros y stream de eventos) | `make bronze` | `docker compose run --rm spark python -m src.ingest.batch_masters` y luego `... -m src.ingest.stream_events` |
| Calidad sobre Bronze y sandbox de fixtures (D20) | `make quality` | `docker compose run --rm spark python -m src.quality.events` y luego `... -m src.quality.sandbox` |
| Silver (dimensiones, eventos, features, facturación y tickets) | `make silver` | `docker compose run --rm spark python -m src.silver.run` |
| Gold (cinco marts requeridos y agregados para P2 y P3) | `make gold` | `docker compose run --rm spark python -m src.gold.run` |
| Serving de P1–P5 (upserts y recarga del Top-N) | `make serving` | `docker compose run --rm spark python -m src.serving.load_cassandra` |
| Consultas P1–P5 con `cqlsh` y el driver | `make queries` | `docker compose run --rm --no-deps -T --entrypoint cqlsh cassandra-init cassandra 9042 -f /cql/03_queries.cql` y `docker compose run --rm spark python -m src.serving.queries` |
| Verificar AstraDB (escritura, lectura, upsert y `TRUNCATE`) | `make check-astra` | `docker compose run --rm spark python infra/check_astra.py` |
| Cualquier regla contra AstraDB (perfil cloud, D17), con el token y el bundle del [Quickstart cloud](../README.md#perfil-cloud-colab--astradb) | `make <regla> PROFILE=cloud` | `docker compose run --rm --no-deps -e PIPELINE_PROFILE=cloud spark <comando>` |
| Emular Colab (Python 3.12) contra AstraDB (D22) | `make colab-emu` | Ver la regla `colab-emu` del `Makefile` |
| Prueba de idempotencia O6 (3 corridas) | `make idempotency` | `docker compose run --rm spark python -m src.idempotency` |
| Demo de near real-time O7: dos llegadas con trigger de 10 s, en un lake temporal (D18) | `make stream-demo` | `docker compose run --rm --no-deps spark python infra/stream_demo.py` |
| Terminal en el contenedor de Spark | `make shell` | `docker compose run --rm spark bash` |
| `cqlsh` contra Cassandra | `make cqlsh` | `docker compose exec cassandra cqlsh` |
| Ver logs | `make logs` | `docker compose logs -f` |
| Apagar (conserva los datos de Cassandra) | `make down` | `docker compose down` |
| Apagar y borrar los datos de Cassandra | `make reset` | `docker compose down -v` |

La primera vez `make up` tarda unos minutos: construye la imagen (~1,1 GB) y Cassandra demora
~1 minuto en quedar healthy. Después, `up` tarda segundos.

`make queries` guarda las dos salidas en `evidence/final/serving/`. Con los comandos de la columna Windows, el driver exporta el informe Markdown y `cqlsh` muestra su salida en la terminal. `make idempotency` genera el informe Markdown y su JSON en `evidence/final/idempotencia/`. `make check-astra` y `make colab-emu` escriben en `evidence/final/cloud/`. `make stream-demo` escribe `evidence/final/streaming/demo.json`.

`make check` verifica las versiones de Python, Java y PySpark, la escritura y
lectura con el connector (dos veces, para comprobar que el upsert no duplica) y `TRUNCATE` con
`cassandra-driver`. Salida esperada:

```
Versiones
  OK     Python 3.11.x
  OK     Java 17
  OK     PySpark 3.5.9
Cassandra
  OK     cassandra-driver conectado a cassandra:9042, keyspace `cloud_analytics` presente
  OK     SparkSession con com.datastax.spark:spark-cassandra-connector_2.12:3.5.1
  OK     connector: 2 escrituras de 3 filas, 3 leídas (upsert por clave primaria)
  OK     cassandra-driver: TRUNCATE deja la tabla vacía (D14)
Entorno listo.
```

## Problemas conocidos

| Síntoma | Causa | Solución |
|---|---|---|
| `apt-get` falla con `At least one invalid signature was encountered` al construir | El disco virtual de Docker Desktop está lleno | `docker system df` y liberar espacio (`docker builder prune`, `docker image prune`) o agrandar el disco en Settings → Resources |
| `cassandra` no queda healthy o se reinicia | Poca memoria para Docker (usa ~1,8 GB) | Darle al menos 4 GB a Docker Desktop |
| `port is already allocated` en 8888, 4040 o 9042 | Otro Jupyter, Spark o Cassandra corriendo en el host | Cerrarlo o cambiar el puerto del lado izquierdo en `docker-compose.yml` |
| `falta la variable de entorno ASTRA_DB_TOKEN` | No hay `.env` o está vacío | `cp .env.example .env` y completar el token |
| `no existe el secure connect bundle` | El `.zip` no está en la raíz del repo con ese nombre | Copiarlo como `secure-connect-cloud-analytics.zip` o definir `ASTRA_BUNDLE_PATH` en `.env` (ruta dentro del contenedor, `/workspace/...`) |
| `no hay conexión con AstraDB` | Base hibernada por inactividad o token vencido | Reactivar la base desde la consola de Astra (tarda ~1 minuto) o generar otro token |
| `no hay conexión con Cassandra` en `make check` | Cassandra todavía arrancando | Esperar a que `docker compose ps` la muestre `healthy` |

## Sin Docker (venv)

Funciona igual si se tiene **Python 3.11 y Java 17** en el host. Con Python 3.12+ o Java 21
PySpark 3.5 no está soportado oficialmente.

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d cassandra cassandra-init   # Cassandra sigue en Docker
python infra/check_env.py                        # CASSANDRA_HOST vale localhost por defecto
```
