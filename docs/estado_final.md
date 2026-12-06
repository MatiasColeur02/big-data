# Trazabilidad de la entrega final

**Fecha límite: lunes 07/12/2026 · 21:30 h** · Última revisión: 06/12/2026

Relación entre lo que pide la consigna para la [evaluación final](Consigna_Proyecto_Integrador_Big_Data_ITBA_2C_2026.md#7-evaluación-final) y el archivo del repositorio que lo cubre.

Estados: **Cubierto** · **Parcial** · **Pendiente**

---

## 1. Artefactos finales (§7.5)

| # | Artefacto | Archivo | Estado | Observación |
|---|---|---|---|---|
| 1 | Repositorio definitivo: código, notebooks, configuración, pruebas, scripts CQL y evidencias | `src/` · `notebooks/` · `config/` · [`tests/`](../tests/) · `src/serving/cql/` · [`evidence/final/`](../evidence/final/) | Cubierto | 86 pruebas en Docker |
| 2 | README Quickstart | [`README.md`](../README.md) · [`infra/README.md`](../infra/README.md) | Cubierto | [Validado desde un clon limpio de `main` en `ddc3859`](../evidence/final/quickstart/README.md) |
| 3 | Documentación técnica | [`arquitectura_v3.svg`](arquitectura_v3.svg) · [`diccionario_datos.md`](diccionario_datos.md) · [`decisions.md`](decisions.md) · [`gobierno.md`](gobierno.md) · [`idempotencia.md`](idempotencia.md) | Cubierto | Modelo de serving en la §5 · [limitaciones](../README.md#limitaciones) en el README |
| 4 | Presentación ejecutiva | — | Pendiente | Ítem 16 del [backlog](backlog_final.md) |
| 5 | Video explicativo | — | Pendiente | Ítem 17 del backlog |
| 6 | Defensa oral remota | — | Pendiente | Ítem 18 del backlog y C25 de [`plan_correcciones.md`](plan_correcciones.md) |

Documentos de apoyo: [`plan_correcciones.md`](plan_correcciones.md) (feedback de las dos entregas y qué se hizo), [`backlog_final.md`](backlog_final.md) (estado de cada ítem) y [`matriz_requisito_componente.md`](matriz_requisito_componente.md) (requisitos → componentes).

---

## 2. Alcance funcional y técnico (§7.2)

| # | Requisito | Implementación | Estado | Evidencia |
|---|---|---|---|---|
| 1 | Pipeline completo con batch y streaming | [`pipeline.py`](../src/pipeline.py) · [`batch_masters.py`](../src/ingest/batch_masters.py) · `stream_events.py` | Cubierto | [Quickstart](../evidence/final/quickstart/README.md) · [demo de streaming O7](../evidence/final/streaming/README.md) |
| 2 | Arquitectura final y trazabilidad | [`arquitectura_v3.svg`](arquitectura_v3.svg) · [matriz](matriz_requisito_componente.md) | Cubierto | Este documento |
| 3 | Data Lake en Parquet: particionamiento, promoción, calidad y evolución de esquema | `src/` · [diccionario](diccionario_datos.md) | Cubierto | Partición por fecha en [D3](decisions.md#d3--particionar-solo-por-fecha-nunca-por-fecha--servicio), esquema v1 → v2 en [D5](decisions.md#d5--esquema-único-v1v2-no-dos-tablas), promoción en [D10](decisions.md#d10--zonas-promoción-y-repo) |
| 4 | Spark con logs, conteos y resultados | [`run_log.py`](../src/common/run_log.py) | Cubierto | [Registro del Quickstart](../evidence/final/quickstart/runs.jsonl) · [inventario y conteos](../evidence/final/idempotencia/cassandra.md) |
| 5 | Serving query-first en Cassandra/AstraDB, con los cinco marts de §7.3 | [DDL](../src/serving/cql/02_tables.cql) · [CQL](../src/serving/cql/03_queries.cql) | Cubierto | [Inventario de Gold](../evidence/final/gold/gold_report.json) · §5 y §6 |
| 6 | Analítica integrada | `src/gold/anomalies.py` · [D9](decisions.md#d9--anomalías-mad-no-z-score) | Cubierto | MAD por organización y servicio: [134 anomalías entre 11.050 observaciones](../evidence/final/gold/anomalies.md) |
| 7 | Calidad, quarantine, metadatos, linaje, responsabilidades, seguridad y observabilidad | `src/quality/` · [`gobierno.md`](gobierno.md) | Cubierto | [Calidad del dataset](../evidence/final/quality/quality_report.json) · [quarantine con fixtures](../evidence/final/quality/quarantine_samples.md) |
| 8 | Configuración externa, errores, idempotencia, pruebas y reinicio | [`config/`](../config/README.md) · [`idempotencia.md`](idempotencia.md) | Cubierto | 86 pruebas · tres corridas sin duplicados en [Cassandra](../evidence/final/idempotencia/cassandra.md) y [AstraDB](../evidence/final/idempotencia/astradb.md) |
| 9 | Documentación técnica y presentación ejecutiva | Ver §1 | Parcial | Falta la presentación |
| 10 | Demostración remota y defensa oral | [Notebook 02](../notebooks/02_pipeline.ipynb) en Colab | Parcial | [Corrida en Colab real](#6-evidencia-cloud-final) · falta la defensa |

---

## 3. Criterios de aceptación final (§7.6)

| Criterio | Estado | Sustento |
|---|---|---|
| El flujo end-to-end se ejecuta y cumple el alcance mínimo | Cubierto | [Quickstart en `ddc3859`](../evidence/final/quickstart/README.md) · [Colab](../evidence/final/cloud/runs_colab_real_astradb.jsonl) |
| Las cinco consultas se responden desde Cassandra/AstraDB con evidencias | Cubierto | §5 y §6 |
| La arquitectura y la documentación coinciden con el producto real | Cubierto | `arquitectura_v3.svg` · `diccionario_datos.md` |
| Idempotente, con reinicio y reproceso sin duplicar | Cubierto | `idempotencia/` · 0 duplicados en las tres corridas |
| Calidad, quarantine, metadatos y linaje verificables | Cubierto | `quality/` · `gobierno.md` §2–§4 |
| Sin credenciales ni datos sensibles | Cubierto | [Revisión del historial con Gitleaks](gobierno.md#5-seguridad-y-acceso) |
| Reproducible en forma remota mediante el Quickstart | Cubierto | Clon limpio de `main` y Colab real contra AstraDB |
| Presentación, video y defensa con storytelling técnico coherente | Pendiente | Ítems 16–18 del backlog |

---

## 4. Checklist de entrega (§9.3)

- [x] Pipeline completo batch y streaming
- [x] Data Lake y arquitectura final consistentes
- [x] Marts Gold para los dominios requeridos
- [x] Cinco consultas obligatorias desde Cassandra/AstraDB
- [x] Analítica o ML integrado
- [x] Calidad, quarantine, metadatos, linaje, seguridad y observabilidad
- [x] Idempotencia, pruebas, configuración externa y manejo de errores
- [x] Repositorio final sin secretos
- [x] README Quickstart validado desde un entorno limpio
- [x] Documentación técnica y diccionario de datos
- [ ] Presentación ejecutiva
- [ ] Video explicativo
- [ ] Demostración y defensa oral preparadas

Cierre del repositorio:

- [x] Quickstart probado desde un clon limpio de `main` (`ddc3859`)
- [x] Capturas de P3–P5 en la consola de Astra
- [x] Notebook corrido en Google Colab real contra AstraDB
- [x] Historial sin credenciales hasta `ddc3859`
- [x] Escaneo de credenciales sobre el `main` final (`037a079`)
- [ ] Tag `v3.0-final`

---

## 5. Consultas obligatorias (§7.4)

El informe local reúne el CQL, la justificación de las claves y las filas devueltas por cada consulta. [Informe del driver](../evidence/final/serving/queries_cassandra.md) · [Salida de cqlsh](../evidence/final/serving/cqlsh_queries.txt)

| Pregunta | Tabla de serving | Diseño |
|---|---|---|
| P1 · Costos y requests diarios por organización y servicio | `org_daily_usage_by_service` | Partición por organización, orden por fecha y servicio. |
| P2 · Top-N servicios por costo en los últimos 14 días | `org_service_cost_14d` | Ventana calculada en Spark y costo acumulado en orden descendente por organización. |
| P3 · Tickets críticos y tasa de incumplimiento diario de SLA | `tickets_by_severity_date` | Partición por severidad y rango de 30 días por fecha. [Decisión D27](decisions.md#d27--p3-se-sirve-global-por-severidad-primary-key-severity-ticket_date). |
| P4 · Facturación mensual neta en USD | `revenue_by_org_month` | Partición por organización y orden por mes. Créditos e impuestos convertidos a USD en Silver. |
| P5 · Tokens GenAI y costo por día | `genai_tokens_by_org_date` | Partición por organización y orden por día, con filas para los días con tokens medidos. |

---

## 6. Evidencia cloud final

En las corridas finales contra AstraDB desde Docker y desde Google Colab, las seis etapas terminaron en `ok`. P1–P5 devolvieron 34, 5, 15, 3 y 5 filas respectivamente, con los mismos valores en ambas corridas. Colab ejecutó la revisión `d5cfedb`, con el mismo código que `main` en `ddc3859`, con Python 3.13.18 y PySpark 3.5.9. [Captura del setup en Colab](../evidence/final/cloud/colab_setup.png) · [Capturas de P1–P2 de la segunda entrega](../evidence/entrega2/cloud/README.md)

| Verificación | Evidencia | Estado |
|---|---|---|
| `make pipeline PROFILE=cloud` | [Resultados de P1–P5](../evidence/final/serving/queries_astradb.md) · [Registro de las seis etapas](../evidence/final/cloud/runs_pipeline_astradb.jsonl) | Verificado con el comando equivalente de Docker Compose |
| `make idempotency PROFILE=cloud` | [Informe de idempotencia en AstraDB](../evidence/final/idempotencia/astradb.md) · [Datos de las corridas](../evidence/final/idempotencia/astradb.json) | Verificado con Docker Compose. Cero claves duplicadas en los controles y mismos conteos y sumas en las cinco tablas |
| `02_pipeline.ipynb` en Colab real con P1–P5 | [Registro de las seis etapas](../evidence/final/cloud/runs_colab_real_astradb.jsonl) · [Resultados de P1–P5](../evidence/final/cloud/queries_colab_real_astradb.md) · [Revisión y versiones del runtime](../evidence/final/cloud/colab_setup.png) · [Resumen de etapas](../evidence/final/cloud/colab_resumen.png) · [Carga y P1–P5 en AstraDB](../evidence/final/cloud/colab_serving.png) | Verificado en un runtime de Google Colab con serving en AstraDB |
| P3–P5 en la consola CQL de Astra | [P3 · 15 filas](../evidence/final/cloud/astra_console_p3.png) · [P4 · 3 filas](../evidence/final/cloud/astra_console_p4.png) · [P5 · 5 filas](../evidence/final/cloud/astra_console_p5.png) | Verificado en la consola del portal de Astra, región `us-east-2`. Capturas del área de la consola |
