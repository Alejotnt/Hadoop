# Proyecto Kafka: saturación de estaciones Bicing (Barcelona) en Near Real-Time

**Autor:** Alejandro Palma Cárcamo · GitHub [@Alejotnt](https://github.com/Alejotnt)
**Asignatura:** Big Data · INACAP · Implementación práctica integradora (individual)

**Dashboard público (Looker Studio):** https://lookerstudio.google.com/reporting/bb9c0a0f-f8f0-4b85-8f71-f83d02ffb55b/page/TlJ0C

## Qué resuelve
El proyecto calcula **cuántas estaciones de Bicing no tienen espacios libres** para devolver bicicletas y **qué porcentaje del total representan**. Lo hace con datos reales de la API pública Citybikes, procesados en Near Real-Time.

```text
API Citybikes (station_status.json)
   └─> productor_citybikes.py ──> Kafka: tópico bicing_saturacion_Alejotnt (3 particiones, RF 1)
          └─> procesamiento_spark.py (Spark Structured Streaming, checkpoint propio)
                 ├─ observación más reciente por estación (last_reported)
                 ├─ indicadores en cada micro-lote
                 └─ corte analítico batch ──> resultados/indicadores.json
                        └─> Google Sheets ──> Looker Studio (dashboard público)
```

## Contenido de la carpeta
| Archivo | Descripción |
|---|---|
| `productor_citybikes.py` | Consulta periódicamente la API y publica **cada estación como un mensaje JSON** en Kafka, con `station_id` como clave. Muestra la partición y el offset de cada publicación. |
| `procesamiento_spark.py` | Modo `streaming`: `readStream` desde Kafka, esquema explícito, checkpoint propio, deduplicación e indicadores por micro-lote. Modo `batch`: corte analítico que escribe el JSON de resultados. |
| `resultados/indicadores.json` | Archivo **original generado por Spark** con los indicadores del corte. |
| `resultados/comparacion.json` | Generado por Spark: estaciones con y sin espacios libres, para el gráfico comparativo. |
| `evidencias/kafka.png` | Tópico con 3 particiones y replicación 1, productor publicando con partición y offset, y consumo de mensajes. |
| `evidencias/spark.png` | Ejecución streaming (micro-lotes e indicadores) y, aparte, el cálculo analítico posterior. |
| `evidencias/streaming.log` | Salida completa de la ejecución streaming mostrada en `spark.png`. |

## Indicadores (calculados con Spark)
- **Observación vigente:** para cada `station_id` se conserva solo la observación con el `last_reported` más reciente (`row_number()` sobre una ventana por estación). Si dos reportes tienen la misma marca temporal, gana el mensaje publicado último en Kafka (mayor offset). Así la elección es siempre la misma.
- **Indicador 1:** estaciones con `num_docks_available = 0`.
- **Indicador 2:** `estaciones sin espacios libres / total de estaciones analizadas × 100`, redondeado a 2 decimales. Si no hay estaciones analizadas, el porcentaje queda nulo y no se informa como resultado válido.
- El JSON incluye además el total de estaciones, las estaciones con espacios libres y la fecha del cálculo (UTC).

### Resultado del corte analítico
| fecha_calculo (UTC) | total_estaciones | sin espacios libres | con espacios libres | % sin espacios libres |
|---|---|---|---|---|
| 2026-12-03 22:24:51 | 547 | **18** | 529 | **3.29 %** |

- **Captura:** 3 consultas a la API, una por minuto, entre las 22:21:36 y las 22:23:39 UTC. Son 1.641 mensajes (547 estaciones × 3) y Spark los procesó en tres micro-lotes. Tras la deduplicación quedan 547 estaciones vigentes.
- **Consistencia:** los mismos valores aparecen en la salida de Spark (`spark.png`), en `resultados/indicadores.json`, en Google Sheets y en el dashboard de Looker Studio.

## Cómo ejecutar
Requisitos: la infraestructura Docker del repositorio en una instancia Linux (Kafka 3.9 y Spark 2.4.0), y Python 3 en el anfitrión con `requests` y `kafka-python`.

```bash
# 1. Infraestructura (desde la carpeta del repositorio)
sudo docker compose -f docker-compose.yml --env-file hadoop-hive.env up -d namenode datanode spark-master spark-worker zookeeper kafka

# 2. Tópico propio: 3 particiones, factor de replicación 1
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --topic bicing_saturacion_Alejotnt --partitions 3 --replication-factor 1'
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --describe --topic bicing_saturacion_Alejotnt'

# 3. Entorno Python del productor
python3 -m venv ~/kafka_usgs/.venv && source ~/kafka_usgs/.venv/bin/activate
python -m pip install requests kafka-python

# 4. Spark Structured Streaming (terminal 1). El programa se copia al contenedor spark-master
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
sudo docker exec -e PYSPARK_PYTHON=python3 -e PYSPARK_DRIVER_PYTHON=python3 spark-master \
  /spark/bin/spark-submit --master local[1] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /tmp/procesamiento_spark.py streaming

# 5. Productor (terminal 2): 3 consultas, una por minuto (--consultas 0 = sin fin)
python productor_citybikes.py --consultas 3 --intervalo 60

# 6. Detener el streaming con Ctrl+C y calcular el corte analítico
sudo docker exec -e PYSPARK_PYTHON=python3 -e PYSPARK_DRIVER_PYTHON=python3 spark-master \
  /spark/bin/spark-submit --master local[1] /tmp/procesamiento_spark.py batch

# 7. Recuperar el JSON generado por Spark
sudo docker cp spark-master:/tmp/bicing_Alejotnt/resultados/. ./salida_spark/
cp salida_spark/indicadores/part-*.json resultados/indicadores.json
cp salida_spark/comparacion/part-*.json resultados/comparacion.json
```

**Rutas dentro de `spark-master`:**
- Observaciones capturadas: `/tmp/bicing_Alejotnt/observaciones`.
- Checkpoint propio del streaming: `/tmp/bicing_Alejotnt/checkpoint_streaming`.
- Resultados: `/tmp/bicing_Alejotnt/resultados`.

**Variables de entorno opcionales:**
- `KAFKA_BOOTSTRAP_HOST`, para el productor (por defecto `localhost:9092`).
- `KAFKA_BOOTSTRAP_SPARK`, para Spark (por defecto `kafka:9092`).
- `KAFKA_TOPIC` y `BICING_BASE`.

**Notas del entorno:**
- **Kafka:** corre en modo KRaft (imagen `landoop/fast-data-dev`) y debe anunciar una dirección alcanzable desde el anfitrión. En este laboratorio se usó la variable `ADV_HOST=172.27.1.16`, que es la IP fija del contenedor `kafka` en la red del compose.
- **Python de `spark-master`:** el `python` por defecto es 2.7, por eso Spark se ejecuta con `PYSPARK_PYTHON=python3`.

## Dashboard
El dashboard de Looker Studio toma los datos de una hoja de Google Sheets con los resultados de Spark (corte manual). Muestra:
- una tarjeta con las estaciones sin espacios libres;
- una tarjeta con el porcentaje de estaciones sin espacios libres;
- un gráfico comparativo de estaciones con y sin espacios libres;
- la fecha del corte analítico.

**Enlace público:** https://lookerstudio.google.com/reporting/bb9c0a0f-f8f0-4b85-8f71-f83d02ffb55b/page/TlJ0C
