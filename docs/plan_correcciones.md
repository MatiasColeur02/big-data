# Plan de correcciones

Correcciones posteriores a la primera y a la segunda entrega, con prioridad, responsable, fecha objetivo y evidencia esperada. Es lo que pide la consigna como "Plan de correcciones".

---

## 1. Feedback de la primera entrega

| | |
|---|---|
| Puntaje de rúbrica | 9,40 / 10 |
| Penalización IA | 0,00 |
| Nota final | 9 / 10 |
| Devolución | "Presentaron una fundación técnica muy sólida y ordenada. Hay coherencia entre el problema, la arquitectura y la organización del repositorio." |

El feedback no marca correcciones puntuales. Las de abajo salieron de implementar el diseño v1 y medir. Cada una es una decisión nueva en [`decisions.md`](decisions.md), y la decisión que reemplaza quedó marcada como "Actualizada por Dxx".

---

## 2. Correcciones

Prioridad **Alta**: sin la corrección el pipeline da un resultado incorrecto sin error.

| #   | Corrección                                                                                                             | Prioridad | Responsable      | Fecha | Evidencia                        | Estado |
|-----|------------------------------------------------------------------------------------------------------------------------|-----------|------------------|-------|----------------------------------|--------|
| C1  | Bronze de eventos con file sink en `append`, no `foreachBatch` con overwrite: el overwrite pisaba los lotes anteriores | Alta      | Data Lake        | 09/11 | D13 · 43.200 de 43.200 en Bronze | Hecho  |
| C2  | Idempotencia del stream por checkpoint, sin anti-join contra Bronze                                                    | Media     | Data Lake        | 09/11 | D13 · `idempotencia/`            | Hecho  |
| C3  | Compactación en Silver en vez de en Bronze                                                                             | Media     | Data Lake        | 09/11 | D13, D21 · 1.440 archivos a 60   | Hecho  |
| C4  | `TRUNCATE` antes de recargar el Top-N: con upsert, un total distinto creaba una fila nueva                             | Alta      | Arquitectura     | 09/11 | D14 · `check_astra.txt`          | Hecho  |
| C5  | Ventanas de días contra `as_of_date` y no contra la fecha actual                                                       | Alta      | Procesamiento    | 09/11 | D15 · P2 = 5 filas               | Hecho  |
| C6  | Sesión de Spark en UTC: en UTC−3 el 12,6 % de los eventos caía en el día anterior                                      | Alta      | Procesamiento    | 09/11 | D15                              | Hecho  |
| C7  | `event_date` en Quarantine, para controlar O4 por fecha                                                                | Media     | Datos y calidad  | 09/11 | D16 · 60 de 60 fechas            | Hecho  |
| C8  | Dos perfiles, local con Docker y cloud con Colab + Astra, en lugar de Colab + Drive                                    | Alta      | Arquitectura     | 10/11 | D17, D22 · `cloud/`              | Hecho  |
| C9  | Trigger `availableNow` para el pipeline                                                                                | Media     | Data Lake        | 09/11 | D18                              | Hecho  |
| C10 | `value` nulo pasa a Silver marcado, sin imputar                                                                        | Alta      | Datos y calidad  | 09/11 | D19                              | Hecho  |
| C11 | Sandbox con fixtures para mostrar las reglas y el late data                                                            | Media     | Datos y calidad  | 09/11 | D20 · `quality_sandbox/`         | Hecho  |
| C12 | Features en Silver; Gold solo publica                                                                                  | Baja      | Procesamiento    | 09/11 | D21                              | Hecho  |
| C13 | CSV con `escape='"'` y `FAILFAST`: `resources.csv` corría columnas sin error                                           | Alta      | Data Lake        | 09/11 | `tests/test_batch_masters.py`    | Hecho  |
| C14 | Diagrama v2 con solo lo implementado                                                                                   | Media     | Arquitectura     | 12/11 | `arquitectura_v2.svg`            | Hecho  |
| C15 | Matriz requisito-componente con los archivos reales                                                                    | Baja      | Documento y repo | 12/11 | `matriz_requisito_componente.md` | Hecho  |
| C16 | README con el estado actual y el Quickstart                                                                            | Media     | Documento y repo | 12/11 | `README.md`                      | Hecho  |
| C17 | Decisiones abiertas cerradas: AstraDB y Docker, anomalías, sin SCD2                                                    | Baja      | Arquitectura     | 10/11 | `decisions.md`                   | Hecho  |

---

## 3. Feedback de la segunda entrega

|                    |                                                                                                                                                                                                                                                                                                                                                                                                        |
|--------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Puntaje de rúbrica | 9,98 / 10                                                                                                                                                                                                                                                                                                                                                                                              |
| Nota final         | 10 / 10                                                                                                                                                                                                                                                                                                                                                                                                |
| Devolución         | El único descuento fue en Defensa (9,5): falta verificar que todos puedan explicar las decisiones más delicadas, en especial streaming, checkpoints, fechas y Cassandra. Para la entrega final: cerrar los marts y las consultas restantes, mantener la reproducibilidad desde cero, explicar con precisión por qué funciona cada mecanismo de idempotencia y no agregar infraestructura por agregarla |

Las correcciones de abajo responden a cada punto. Las que cambian el diseño son una decisión nueva en [`decisions.md`](decisions.md) (D23–D27).

---

## 4. Correcciones de la entrega final

Prioridad **Alta**: la consigna o el feedback lo piden explícitamente para la entrega final.

| #   | Corrección                                                                                       | Prioridad | Responsable              | Fecha | Evidencia                                      | Estado    |
|-----|--------------------------------------------------------------------------------------------------|-----------|--------------------------|-------|------------------------------------------------|-----------|
| C18 | Silver de `billing_monthly` y `support_tickets` con las reglas de FX, créditos y CSAT            | Alta      | Procesamiento            | 29/11 | D24, D26 · 160 FX corregidos, 40 CSAT anulados | Hecho     |
| C19 | Marts de P3–P5: `tickets_by_org_date`, `revenue_by_org_month` y `genai_tokens_by_org_date`       | Alta      | Procesamiento            | 29/11 | D23–D25 · `evidence/final/gold/`               | Hecho     |
| C20 | P3–P5 en Cassandra, con P3 global por severidad                                                  | Alta      | Arquitectura             | 30/11 | D27 · `evidence/final/serving/`                | Hecho     |
| C21 | Prueba de idempotencia con las 5 tablas, comparando filas y una suma por tabla                   | Alta      | Arquitectura             | 30/11 | `evidence/final/idempotencia/`                 | Hecho     |
| C22 | Documento que explica por qué funciona cada mecanismo de idempotencia                            | Alta      | Arquitectura · Data Lake | 30/11 | [`idempotencia.md`](idempotencia.md)           | Hecho     |
| C23 | Sin infraestructura nueva: se descartan CI, alertas y reproceso incremental                      | Media     | Todos                    | 30/11 | [`backlog_final.md`](backlog_final.md) §2      | Hecho     |
| C24 | Quickstart desde un clon limpio de `main`                                                        | Alta      | Documento y repo         | 01/12 | [`quickstart/`](../evidence/final/quickstart/README.md) · `ddc3859` | Hecho     |
| C25 | Rotación de defensa: cada integrante explica streaming, checkpoints, fechas y Cassandra sin leer | Alta      | Todos                    | 06/12 | Ensayos                                        | En curso  |
