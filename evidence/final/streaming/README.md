# Demo de Structured Streaming (O7)

La corrida del 30/11/2026 usó `python -m src.ingest.stream_events --profile local --demo 60` con un trigger de **10 segundos** y una carpeta de entrada inicialmente vacía. Después de arrancar el stream, el script publicó el primer JSONL del dataset. Publicó el segundo cuando Spark confirmó el primer micro-lote en el checkpoint. [Registro de la corrida](demo.json)

| Archivo publicado | Filas | Micro-lote | Tiempo hasta observar el commit |
|---|---:|---:|---:|
| `events_part_0000.jsonl` | 360 | 0 | 16,00 s |
| `events_part_0001.jsonl` | 360 | 1 | 3,64 s |

Bronze terminó con **720 filas y 720 IDs distintos**, cero duplicados descartados y cero descartes por watermark. El tiempo se mide desde la publicación del archivo hasta observar su commit, con sondeo cada 100 ms. Es una medición de Landing a Bronze en el entorno local para dos llegadas controladas.

## Reproducir

Desde la raíz del proyecto, con la imagen construida (`make up`).

```bash
make stream-demo
# sin make: docker compose run --rm --no-deps spark python infra/stream_demo.py
```

El script usa un lake temporal con Spark `local[2]` y guarda los tiempos y el registro del job en `demo.json`. Lee los dos archivos del dataset y usa copias para las llegadas, así que no toca el lake principal. [Script de la demo](../../../infra/stream_demo.py)
