# Idempotencia de punta a punta

Correr el pipeline una, dos o tres veces, con o sin `make clean` en el medio, deja **las mismas filas
y los mismos valores** en todo el lake y en las cinco tablas de Cassandra/AstraDB (O6). Ninguna capa
depende de una sola protección: cada una tiene su propio mecanismo, y este documento explica por qué
funciona cada uno y qué se rompería sin él.

Prueba: `make idempotency` (o `PROFILE=cloud` para Astra) corre (1) `clean` + pipeline, (2) pipeline
sin limpiar y (3) `clean` + pipeline, y compara las tres fotos. Resultado en
[`evidence/final/idempotencia/cassandra.md`](../evidence/final/idempotencia/cassandra.md).

---

## Un mecanismo por capa

| Capa | Mecanismo | Qué protege | Por qué funciona | Qué pasaría sin él | Prueba |
|---|---|---|---|---|---|
| Bronze · eventos | **Checkpoint + file sink en `append`** (D13) | Que un archivo JSONL se lea dos veces | El checkpoint guarda qué archivos de Landing ya se leyeron (`sources/`, `offsets/`) y qué lotes se confirmaron (`commits/`). `_spark_metadata/` del sink lista qué archivos de salida son válidos. Re-ejecutar no encuentra archivos nuevos y no escribe nada | Con `foreachBatch` + overwrite, cada lote pisaría al anterior y Bronze quedaría con un solo lote. Con `foreachBatch` + `append`, un lote que falla después de escribir se repite (at-least-once) | Corrida 2: 43.200 en Bronze, igual que la 1 |
| Bronze · eventos | **`dropDuplicatesWithinWatermark("event_id")`** con watermark de 60 días (D6) | Un `event_id` repetido dentro del stream | El estado de la deduplicación vive en el checkpoint y recuerda los `event_id` vistos durante 60 días de tiempo de evento | El duplicado entra a Bronze (después lo para Silver, ver abajo) | Sandbox D20: `evt_nwlh5boz2guf` repetido → `dropped_duplicates = 1` |
| Bronze · maestros | **Overwrite estático completo** + dedupe por PK (D3) | Que una re-ingesta sume filas | Cada corrida reemplaza la tabla entera desde el CSV | Cada corrida duplicaría los maestros | 0 duplicados en la foto |
| Silver · eventos | **Regla `event_id` único: BLOQUEA** (D7, D16) | Un duplicado que llegó después del watermark | Se queda el de menor `ingest_ts` y el resto va a Quarantine. Es la red de seguridad del stream | Un evento tardío repetido se contaría dos veces en el costo | Sandbox D20 + `bronze = silver + quarantine` por fecha (O4) |
| Silver y Gold | **Overwrite dinámico por partición** (`partitionOverwriteMode=dynamic`, D10) | Que recalcular una fecha sume en vez de reemplazar | Cada job recalcula todas las fechas y Spark reemplaza solo las particiones que escribe | Con `append`, cada corrida duplicaría Silver y Gold | Corridas 1 y 2: mismas filas en las 7 tablas Gold |
| Silver y Gold · tablas chicas | **Overwrite estático, un archivo** (dims, `billing_monthly`, `support_tickets`, Top-N, marts de P3–P5) | Lo mismo para tablas sin partición | Se reemplaza la carpeta completa | Igual que arriba | Corridas 1–3 |
| Gold | **`as_of_date` fijo, nunca `now()`** (D15) | Que la ventana de 14 o 30 días cambie según el día en que se corre | Es la fecha de la config o `max(event_date)`: depende solo de los datos | En diciembre de 2026, P2 y P3 devolverían vacío, y dos corridas en días distintos darían resultados distintos | `test_as_of_date_de_la_config` |
| Cassandra · P1, P3, P4, P5 | **Clave natural sin métricas → upsert** (D14) | Que recargar duplique filas | En Cassandra todo `INSERT` es upsert por clave primaria: la misma clave pisa la misma fila | Con una métrica en la clave, un valor nuevo crearía otra fila (ver P2) | Corridas 1–3: 11.050, 364, 240 y 848 filas |
| Cassandra · P2 | **`TRUNCATE` + recarga** (D14) | Un Top-N con dos filas para el mismo servicio | `total_cost_usd` es clustering key: si cambia, es otra clave. Se vacía la tabla después de materializar el cálculo y antes de escribir | P2 mostraría el mismo servicio dos veces con totales distintos | Corridas 1–3: 262 filas |
| Cassandra | **`ignoreNulls`** al escribir (D14) | Tombstones en cada recarga | Un null escrito es un tombstone. No escribirlo deja la celda como estaba (vacía) | Miles de tombstones por carga y warnings al leer | D14 |

---

## Tablas de Cassandra

| Tabla | Consulta | Clave | Recarga | Filas | Métrica comparada en la prueba |
|---|---|---|---|---:|---|
| `org_daily_usage_by_service` | P1 | `((org_id), usage_date, service)` | upsert | 11.050 | Σ `daily_cost_usd` = 147.433,98 |
| `org_service_cost_14d` | P2 | `((org_id), total_cost_usd, service)` | `TRUNCATE` + carga | 262 | Σ `total_cost_usd` = 33.998,57 |
| `tickets_by_severity_date` | P3 | `((severity), ticket_date)` | upsert | 364 | Σ `tickets` = 1.000 |
| `revenue_by_org_month` | P4 | `((org_id), month)` | upsert | 240 | Σ `net_revenue_usd` = 164.293,06 |
| `genai_tokens_by_org_date` | P5 | `((org_id), usage_date)` | upsert | 848 | Σ `genai_tokens` = 2.558.359 |

La prueba compara filas **y** una suma por tabla: dos cargas con el mismo conteo pero valores
distintos también fallan.

---

## Las preguntas de "¿y si…?"

**¿Y si se borra solo el checkpoint?** La consulta vuelve a numerar los lotes desde 0. El sink los
encuentra ya registrados en `_spark_metadata/` y no escribe nada: Bronze queda como estaba y no hay
error. **¿Y si se borra solo la salida?** El checkpoint da los 120
archivos por leídos y Bronze queda vacío. Ninguno de los dos casos da error, por eso `make clean`
borra **siempre juntos** el lake y los checkpoints (D13).

**¿Y si se corre dos veces sin limpiar?** El stream no encuentra archivos nuevos, Silver y Gold
reemplazan sus particiones con el mismo contenido y Cassandra hace upsert de las mismas claves. Es la
corrida 2 de la prueba.

**¿Y si cambia un dato y se reprocesa?** Silver y Gold se recalculan enteros. En Cassandra, las tablas
con clave natural pisan la fila. El Top-N se vacía y se recarga, porque ahí el valor es parte de la clave.

**¿Y si una fecha desaparece de los datos?** El overwrite dinámico solo reemplaza las particiones que
escribe: la partición vieja quedaría. No pasa con un Landing fijo, y `make clean` lo resuelve. Es el
límite conocido de este mecanismo.

**¿Y si falla a mitad de una corrida?** El pipeline se detiene en la etapa que falló y la registra
como `failed` en `runs.jsonl`. Volver a correr es seguro: cada etapa es idempotente por sí sola, y un
lote de streaming que no se confirmó se vuelve a procesar sin duplicar, porque el sink lo descarta.

**¿Y si el Top-N falla entre el `TRUNCATE` y la escritura?** El cálculo se materializa **antes** del
`TRUNCATE`, así que un error de Spark deja la tabla como estaba. Si falla la escritura, la tabla queda
vacía hasta la próxima corrida: es aceptable en una carga batch sin lectores concurrentes (D14).
