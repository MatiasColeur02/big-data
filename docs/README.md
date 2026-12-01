# docs/

## Entrega final · 07/12/2026

| Archivo                                                            | Qué es                                                                                                                    |
|--------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------|
| [`estado_final.md`](estado_final.md)                               | Trazabilidad de la consigna final, evidencias locales y validación cloud                                                  |
| `arquitectura_v3.svg` · `.png`                                     | **Documentación técnica** · Arquitectura final, con solo lo implementado: los 5 marts y las 5 tablas del serving          |
| [`diccionario_datos.md`](diccionario_datos.md)                     | **Documentación técnica** · Diccionario de datos: cada tabla del lake y de Cassandra, con columnas, tipos, origen y regla |
| [`gobierno.md`](gobierno.md)                                       | Gobierno: responsabilidades, calidad, metadatos, linaje, seguridad y observabilidad                                       |
| [`idempotencia.md`](idempotencia.md)                               | Por qué el pipeline no duplica: un mecanismo por capa y su prueba                                                         |
| [`decisions.md`](decisions.md)                                     | Las 27 decisiones técnicas (D23–D27 son de esta entrega)                                                                  |
| [`plan_correcciones.md`](plan_correcciones.md)                     | Feedback de la primera y la segunda entrega, y qué se hizo con cada punto                                                 |
| [`backlog_final.md`](backlog_final.md)                             | Backlog de la segunda entrega, con el estado final de cada ítem                                                           |
| [`matriz_requisito_componente.md`](matriz_requisito_componente.md) | Trazabilidad preguntas / requisitos / 5V → componentes, actualizada                                                       |

## Segunda entrega · 16/11/2026

| Archivo                                                            | Qué es                                                                             |
|--------------------------------------------------------------------|------------------------------------------------------------------------------------|
| [`estado_entrega2.md`](estado_entrega2.md)                         | Trazabilidad: qué pide la consigna para la segunda entrega y qué archivo lo cubre  |
| `arquitectura_v2.svg` · `.png`                                     | **Artefacto 2** · Diagrama de arquitectura v2                                      |
| [`plan_correcciones.md`](plan_correcciones.md)                     | Feedback de la primera entrega y correcciones                                      |
| [`gobierno.md`](gobierno.md)                                       | Gobierno preliminar                                                                |
| [`backlog_final.md`](backlog_final.md)                             | **Artefacto 5** · Backlog para la entrega final                                    |
| [`decisions.md`](decisions.md)                                     | **Artefacto 3** · Las decisiones técnicas D1–D22, con su justificación y evidencia |
| [`matriz_requisito_componente.md`](matriz_requisito_componente.md) | Trazabilidad preguntas / requisitos / 5V → componentes                             |

## Primera entrega · 05/10/2026

| Archivo                                    | Qué es                                                                              |
|--------------------------------------------|-------------------------------------------------------------------------------------|
| [`estado_entrega1.md`](estado_entrega1.md) | Trazabilidad de la primera entrega                                                  |
| [`diseno_v1.md`](diseno_v1.md)             | **Artefacto 1** · Documento de diseño, exportado a [`diseno_v1.pdf`](diseno_v1.pdf) |
| [`plan_inicial.md`](plan_inicial.md)       | **Artefacto 5** · Supuestos, riesgos, esfuerzo, roles, recursos y próximos pasos    |
| `arquitectura_v1.svg` · `.png`             | **Artefacto 3** · Diagrama de arquitectura v1                                       |

El diagrama se edita en el `.svg`, que es texto plano y versiona bien en git; draw.io lo importa
si prefieren editarlo ahí. Para regenerar un PNG desde la raíz del repo (cambiar `v3` por la versión que corresponda):

```bash
python3 -c "import cairosvg; cairosvg.svg2png(url='docs/arquitectura_v3.svg', write_to='docs/arquitectura_v3.png', scale=2, background_color='white')"
```
