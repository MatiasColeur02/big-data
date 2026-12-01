# Cloud Provider Analytics

Proyecto Integrador - **Big Data - ITBA - 2C 2026** - Prof. Diego Mosquera

Pipeline de ETL, streaming y serving para analítica de FinOps, Soporte y Producto sobre datos de un proveedor de nube. PySpark + Structured Streaming + Parquet + Cassandra/AstraDB.


|                     |                                                                                                                                                                                      |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Entrega actual      | **Entrega final · 07/12/2026 · 21:30** |
| Estado              | Pipeline de Landing a serving con **P1–P5 verificadas en Cassandra local y AstraDB**. Estado de la validación en [`docs/estado_final.md`](docs/estado_final.md). |
| Entregas anteriores | Segunda - 16/11/2026 - implementación técnica (tag `v2.0-entrega2`, nota 10/10) · Primera - 05/10/2026 - diseño (tag `v1.0-entrega1`, nota 9/10) |
| Equipo              | Valentina Marti Reta - Nicanor Porto - Matías Coleur - Federico Etchegorry - Julieta Techenski                                                                                       |


---

## Estructura

```
.
├── README.md
├── config/                   ← configuración externalizada, sin credenciales
├── data/                     ← dataset provisto por la cátedra (landing)
├── docs/                     ← todo el material de la entrega
│   ├── estado_final.md       ← trazabilidad de la entrega final
│   ├── estado_entrega2.md    ← trazabilidad de la segunda entrega
│   ├── arquitectura_v3.svg / .png
│   ├── diccionario_datos.md
│   ├── decisions.md          ← decisiones técnicas D1–D27
│   ├── gobierno.md           ← controles, metadatos, linaje, acceso, observabilidad
│   ├── plan_correcciones.md  ← feedback de la 1.ª entrega → cambios
│   ├── backlog_final.md      ← obligatorio / deseable / fuera de alcance
│   ├── matriz_requisito_componente.md
│   └── (1.ª entrega) estado_entrega1.md - diseno_v1 - arquitectura_v1 - plan_inicial.md
├── evidence/                 ← resultados de la entrega final y de entregas anteriores
├── infra/                    ← Dockerfiles, chequeos de entorno y emulador de Colab
├── notebooks/                ← 01 perfilado - 02 pipeline completo
├── src/
│   ├── common/               ← config, sesión de Spark, esquemas, registro de corridas
│   ├── ingest/  quality/  silver/  gold/  serving/
│   ├── pipeline.py           ← orquesta las 6 etapas
│   └── idempotency.py        ← prueba O6
├── tests/                    ← pruebas de configuración, datos, pipeline y serving
├── docker-compose.yml  -  Makefile  -  requirements.txt
```

---

## Arquitectura

El pipeline usa el **patrón Lambda**, con streaming para los eventos de uso y batch para los maestros. El diagrama muestra las capas del lake y las cinco tablas de serving. [Arquitectura v3](docs/arquitectura_v3.png)

```
                    ┌──────────────────┐
  usage_events ────►│ Structured       │──┐
  (120 JSONL)       │ Streaming        │  │
                    └──────────────────┘  │   ┌────────┐   ┌────────┐   ┌───────────┐
                                          ├──►│ BRONZE │──►│ SILVER │──►│   GOLD    │──► Cassandra
                    ┌──────────────────┐  │   │Parquet │   │Parquet │   │  7 tablas │    AstraDB
  7 CSV maestros ──►│ Batch (PySpark)  │──┘   └────────┘   └────────┘   └───────────┘
                    └──────────────────┘            │
                                                    ▼
                                              QUARANTINE
```

---

## Quickstart (perfil local)

Hace falta **Docker**, con al menos 4 GB de RAM. Python 3.11, Java 17, PySpark 3.5.9 y Cassandra 4.1 vienen en contenedores (D17). El perfil local no necesita cuenta ni token.

```bash
# 1. Clonar
git clone https://github.com/MatiasColeur02/big-data
cd big-data

# 2. Levantar Spark + Cassandra (la primera vez construye la imagen: unos minutos)
make up            # Jupyter en http://localhost:8888 - Spark UI en http://localhost:4040
make check         # versiones + escritura, lectura, upsert y TRUNCATE en Cassandra → "Entorno listo."

# 3. Correr el pipeline completo desde cero
make clean         # borra zonas generadas y checkpoints; Landing no se toca
make pipeline      # Bronze → calidad → Silver → Gold → Cassandra, con tabla de estado por etapa

# 4. Ver los resultados
make queries       # P1–P5 con cqlsh y con el driver → evidence/final/serving/
make cqlsh         # consola CQL interactiva (USE cloud_analytics;)

# 5. Pruebas
make test          # pytest dentro del contenedor
make idempotency   # 3 corridas → evidence/final/idempotencia/cassandra.md y .json

# 6. Apagar
make down          # conserva los datos de Cassandra
make reset         # borra también los datos de Cassandra
```

Con los datos incluidos, `make pipeline` termina las seis etapas en `ok`, con **43.200 eventos** en Bronze y Silver y **0 en Quarantine**. Los conteos esperados en Cassandra son los siguientes. [Salida versionada](evidence/final/serving/queries_cassandra.md) · [Conteos por tabla](evidence/final/idempotencia/cassandra.md)

| Consulta | Tabla | Filas |
|---|---|---:|
| P1 · Costos y requests diarios | `org_daily_usage_by_service` | 11.050 |
| P2 · Top-N servicios por costo | `org_service_cost_14d` | 262 |
| P3 · Tickets críticos y tasa de incumplimiento de SLA | `tickets_by_severity_date` | 364 |
| P4 · Facturación neta en USD | `revenue_by_org_month` | 240 |
| P5 · Tokens y costo de GenAI | `genai_tokens_by_org_date` | 848 |

También se puede ejecutar por etapas (`make bronze`, `make quality`, `make silver`, `make gold`,
`make serving`) o desde `notebooks/02_pipeline.ipynb`. Los comandos equivalentes en
`docker compose`, la alternativa sin Docker y los problemas conocidos están en
[`infra/README.md`](infra/README.md).

`make stream-demo` corre la demo de streaming: `--demo` con dos llegadas separadas y el commit de cada micro-lote, en un lake temporal. [Resultado de la demo](evidence/final/streaming/README.md)

El Quickstart se verificó desde un clon limpio y la suite pasó las 86 pruebas en Docker. [Evidencia de ejecución](evidence/final/quickstart/README.md)

---

## Perfil cloud: Colab + AstraDB

El mismo código corre contra **AstraDB** cambiando la config (D17, D22). Necesita una base de prueba
con el keyspace `cloud_analytics` creado desde el portal de Astra, un token
`AstraCS:...` y el secure connect bundle (`.zip`). **Ni el token ni el bundle van al repo.**
El pipeline recarga la tabla Top-N de ese keyspace mediante `TRUNCATE`.

**En Google Colab**

1. Abrir `notebooks/02_pipeline.ipynb` en Colab (*File → Open notebook → GitHub* o *Upload* para usar el archivo local).
2. En el panel de Secrets (ícono de llave), crear `ASTRA_DB_TOKEN` con el token y activar
   *Notebook access*. Si no está, la celda lo pide por prompt sin mostrarlo.
3. Correr la celda **Setup de Colab**: pide el bundle (se guarda en `/content`, fuera del repo),
   instala Java 17 y las dependencias fijadas, clona el repo y deja `PIPELINE_PROFILE=cloud`.
4. *Runtime → Run all*. El lake queda en el disco de la sesión y se regenera desde Landing (D22). Revisar P1–P5 en la sección **Serving** y descargar la evidencia desde el panel de archivos de Colab.
5. Antes de commitear una copia del notebook: *Edit → Clear all outputs* (`tests/test_notebooks.py`
   falla si quedan salidas).

**Desde Docker, sin Colab**

```bash
cp .env.example .env                       # completar ASTRA_DB_TOKEN
cp ~/Downloads/secure-connect-*.zip secure-connect-cloud-analytics.zip   # raíz del repo, ignorado
make check-astra                           # escritura, lectura, upsert y TRUNCATE en Astra
make pipeline PROFILE=cloud                # P1–P5 → evidence/final/serving/queries_astradb.md
make idempotency PROFILE=cloud             # prueba O6 → evidence/final/idempotencia/astradb.md y .json
```

La corrida final en Google Colab completó las seis etapas contra AstraDB. Las filas de P1–P5 coincidieron con las de la corrida cloud desde Docker. [Resultados de Colab](evidence/final/cloud/queries_colab_real_astradb.md) · [Registro de ejecución](evidence/final/cloud/runs_colab_real_astradb.jsonl) · [Validación final](docs/estado_final.md#6-evidencia-cloud-final)

---

## Reproducir el perfilado

Requiere **Python 3.9 o superior**. En macOS se recomienda usar un entorno virtual, puesto que el Python del
sistema es gestionado por el SO y `pip install` directo falla con `externally-managed-environment`.

```bash
git clone https://github.com/MatiasColeur02/big-data
cd big-data

python3 -m venv .venv         
source .venv/bin/activate    

pip install --upgrade pip
pip install pandas tabulate jupyter

jupyter notebook notebooks/01_profiling_landing.ipynb
```

Para salir del entorno, ejecutar `deactivate`. Para volver a entrar en otra sesión, solo
`source .venv/bin/activate`. 

En Windows el único cambio es la activación: `.venv\Scripts\activate`.

**Dependencias:** `pandas` para el perfilado, `tabulate` porque el notebook exporta las tablas con
`.to_markdown()`, y `jupyter` para ejecutarlo.

El notebook lee **solo** desde `data/datalake/landing/`, no escribe nada ahí y tarda menos de un
minuto. Su salida se escribe en `evidence/profiling_landing.md`, que está versionada.

---

## Dataset

Dataset sintético provisto por la cátedra: **47.312 filas, ~13 MB**.


| Fuente                        | Filas              | Grano                 |
| ----------------------------- | ------------------ | --------------------- |
| `usage_events_stream/*.jsonl` | 43.200 (120 × 360) | 1 evento de uso       |
| `marketing_touches.csv`       | 1.500              | 1 interacción         |
| `support_tickets.csv`         | 1.000              | 1 ticket              |
| `users.csv`                   | 800                | 1 usuario             |
| `resources.csv`               | 400                | 1 recurso             |
| `billing_monthly.csv`         | 240                | 1 factura (org × mes) |
| `nps_surveys.csv`             | 92                 | 1 encuesta            |
| `customers_orgs.csv`          | 80                 | 1 organización        |


---

## Logs y errores

Cada etapa escribe en consola con hora y nivel y cada job agrega una línea a  
`data/datalake/_metadata/runs/runs.jsonl` con filas leídas, escritas y rechazadas, duración y estado.
Si una etapa falla, el pipeline se detiene ahí, la registra como `failed` y muestra el error. Los
errores de config, de variables de entorno faltantes y de conexión con Cassandra o Astra traen un
mensaje que dice qué revisar. Los resultados de la entrega final quedan en [`evidence/final/`](evidence/final/).

---

## Limitaciones

- Gold contiene los cinco marts de la consigna y dos agregados para las consultas P2 y P3. `cost_anomaly_mart` y `tickets_by_org_date` se consultan en Parquet. [Inventario de Gold](evidence/final/gold/gold_report.json)
- Quarantine queda vacía en el lake principal porque el dataset no viola las reglas que bloquean. Las reglas se prueban con fixtures (D20).
- El watermark es de 60 días porque cada archivo trae los 60 días mezclados (D6).
- Corre en un solo nodo (`local[*]`).
