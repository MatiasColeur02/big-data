# Validación del Quickstart desde un clon limpio

La corrida del 01/12/2026 usó un clon limpio de `main` en `ddc3859`, descargado de GitHub. Se construyó la imagen del repositorio y se levantó un proyecto de Compose con Cassandra 4.1.12 y un volumen propio. El chequeo de entorno verificó Python 3.11.18, Java 17, PySpark 3.5.9, la conexión a Cassandra, el upsert y el `TRUNCATE` de la tabla de prueba.

Se ejecutaron, en orden, los equivalentes de Docker Compose de `make up`, `make check`, `make clean`, `make pipeline`, `make queries` y `make test`. Las seis etapas terminaron en `ok` en 565 s. Bronze y Silver quedaron con 43.200 eventos, Quarantine con cero y las cinco tablas de Cassandra coincidieron con los conteos de Gold. [Registro de la corrida](runs.jsonl)

| Consulta | Filas devueltas por el driver y por `cqlsh` |
|---|---:|
| P1 | 34 |
| P2 | 5 |
| P3 | 15 |
| P4 | 3 |
| P5 | 5 |

Las salidas de las consultas coincidieron con [`queries_cassandra.md`](../serving/queries_cassandra.md) y [`cqlsh_queries.txt`](../serving/cqlsh_queries.txt), salvo la hora del encabezado. En el mismo entorno Docker, `pytest` terminó con **86 pruebas aprobadas**.
