# -*- coding: utf-8 -*-
"""Spark: saturación de estaciones Bicing (Kafka -> Structured Streaming -> JSON).

Dos modos en el mismo programa:

  streaming (por defecto)
      Consume el tópico propio con readStream, interpreta cada mensaje con un
      esquema explícito y, en cada micro-lote (foreachBatch):
        1. agrega las observaciones nuevas al almacén de observaciones (JSON);
        2. deja UNA observación vigente por estación: la de last_reported más
           reciente; si hay empate de marca temporal, gana el mensaje publicado
           último en Kafka (mayor offset), lo que es determinista;
        3. recalcula los indicadores y los imprime.
      Usa un checkpoint propio (no comparte el de las guías anteriores).

  batch
      Corte analítico final: lee las observaciones capturadas por el streaming,
      aplica la misma deduplicación y escribe el JSON de indicadores con los
      cinco campos exigidos. No reemplaza al streaming: trabaja sobre lo que
      el streaming capturó.

Ejecución (dentro del contenedor spark-master):
  /spark/bin/spark-submit --master "local[1]" \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
      /tmp/procesamiento_spark.py streaming
  /spark/bin/spark-submit --master "local[1]" /tmp/procesamiento_spark.py batch
(con PYSPARK_PYTHON=python3; el JSON queda en /tmp/bicing_Alejotnt/resultados)
"""
import os
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (col, from_json, row_number, count, when,
                                   lit, round as round_, coalesce,
                                   current_timestamp, date_format,
                                   max as max_, sum as sum_, from_unixtime)
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, LongType, BooleanType,
                               TimestampType)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_Alejotnt")
BASE = os.getenv("BICING_BASE", "/tmp/bicing_Alejotnt")
CHECKPOINT = BASE + "/checkpoint_streaming"     # checkpoint propio
OBSERVACIONES = BASE + "/observaciones"         # observaciones capturadas (JSON)
RESULTADOS = BASE + "/resultados"               # indicadores.json / comparacion
MODO = sys.argv[1] if len(sys.argv) > 1 else "streaming"

# Esquema explícito del mensaje que publica productor_citybikes.py
ESQUEMA_MENSAJE = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("is_installed", BooleanType()),
    StructField("is_renting", BooleanType()),
    StructField("is_returning", BooleanType()),
    StructField("fecha_consulta", LongType()),
    StructField("consulta", IntegerType()),
])

# Esquema del almacén de observaciones (mensaje + metadatos de Kafka)
ESQUEMA_OBSERVACION = StructType(ESQUEMA_MENSAJE.fields + [
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
])

spark = (SparkSession.builder
         .master("local[1]")
         .appName("Bicing_Saturacion_" + MODO)
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def observaciones_vigentes(obs):
    """Una sola observación por estación: la más reciente según last_reported.
    Empates: mayor offset de Kafka (la publicación más nueva), luego partición."""
    orden = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("kafka_offset").desc(),
        col("kafka_partition").desc())
    return (obs.filter(col("station_id").isNotNull()
                       & col("num_docks_available").isNotNull())
               .withColumn("n", row_number().over(orden))
               .filter(col("n") == 1)
               .drop("n"))


def calcular_indicadores(vigentes):
    """Indicadores 1 y 2 calculados con Spark sobre la observación vigente."""
    resumen = vigentes.agg(
        count("*").alias("total"),
        coalesce(sum_(when(col("num_docks_available") == 0, 1).otherwise(0)),
                 lit(0)).alias("sin"),
        max_("last_reported").alias("ultimo_reporte"))
    return resumen.select(
        date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss").alias("fecha_calculo"),
        col("total").alias("total_estaciones"),
        col("sin").alias("estaciones_sin_espacios_libres"),
        (col("total") - col("sin")).alias("estaciones_con_espacios_libres"),
        # Sin estaciones analizadas no se informa un porcentaje (queda nulo)
        when(col("total") > 0,
             round_(col("sin") * 100.0 / col("total"), 2))
        .alias("porcentaje_estaciones_sin_espacios_libres"),
        date_format(from_unixtime(col("ultimo_reporte")), "yyyy-MM-dd HH:mm:ss")
        .alias("ultimo_reporte_considerado"),
        lit("UTC").alias("zona_horaria"))


def comparacion(indicadores):
    """Tabla larga para el gráfico comparativo del dashboard."""
    fila = indicadores.collect()[0]
    return spark.createDataFrame(
        [("Sin espacios libres", int(fila["estaciones_sin_espacios_libres"]), fila["fecha_calculo"]),
         ("Con espacios libres", int(fila["estaciones_con_espacios_libres"]), fila["fecha_calculo"])],
        ["situacion", "estaciones", "fecha_calculo"])


def mostrar(indicadores, titulo):
    fila = indicadores.collect()[0]
    print("\n" + "=" * 78)
    print(titulo)
    print("=" * 78)
    print("fecha_calculo (UTC)                       :", fila["fecha_calculo"])
    print("total_estaciones                          :", fila["total_estaciones"])
    print("estaciones_sin_espacios_libres (Ind. 1)   :", fila["estaciones_sin_espacios_libres"])
    print("estaciones_con_espacios_libres            :", fila["estaciones_con_espacios_libres"])
    print("porcentaje_estaciones_sin_espacios_libres :",
          fila["porcentaje_estaciones_sin_espacios_libres"], "% (Ind. 2)")
    print("ultimo_reporte_considerado (UTC)          :", fila["ultimo_reporte_considerado"])
    sys.stdout.flush()


def procesar_lote(lote, id_lote):
    """foreachBatch: se ejecuta por cada micro-lote del streaming."""
    lote.persist()
    nuevos = lote.count()
    if nuevos > 0:
        lote.write.mode("append").json(OBSERVACIONES)
    print("\n[micro-lote %d] mensajes nuevos desde Kafka: %d" % (id_lote, nuevos))
    if nuevos > 0:
        (lote.groupBy("consulta").count().orderBy("consulta")
             .withColumnRenamed("count", "mensajes").show(truncate=False))
        todas = spark.read.schema(ESQUEMA_OBSERVACION).json(OBSERVACIONES)
        vigentes = observaciones_vigentes(todas)
        print("observaciones acumuladas: %d | estaciones vigentes (1 por estación): %d"
              % (todas.count(), vigentes.count()))
        mostrar(calcular_indicadores(vigentes),
                "INDICADORES EN STREAMING tras el micro-lote %d" % id_lote)
    lote.unpersist()


if MODO == "streaming":
    entrada = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .load())
    observaciones = (entrada
        .select(from_json(col("value").cast("string"), ESQUEMA_MENSAJE).alias("m"),
                col("partition").alias("kafka_partition"),
                col("offset").alias("kafka_offset"),
                col("timestamp").alias("kafka_timestamp"))
        .select("m.*", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .filter(col("station_id").isNotNull()))
    print("Streaming iniciado | tópico=%s | checkpoint=%s" % (TOPICO, CHECKPOINT))
    consulta = (observaciones.writeStream
                .foreachBatch(procesar_lote)
                .option("checkpointLocation", CHECKPOINT)
                .trigger(processingTime="10 seconds")
                .start())
    try:
        consulta.awaitTermination()
    except KeyboardInterrupt:
        print("\nStreaming detenido por el usuario (Ctrl+C)")
    finally:
        try:
            if consulta.isActive:
                consulta.stop()
            spark.stop()
        except Exception:
            pass   # al detener con Ctrl+C el contexto ya puede estar cerrado

elif MODO == "batch":
    todas = spark.read.schema(ESQUEMA_OBSERVACION).json(OBSERVACIONES)
    vigentes = observaciones_vigentes(todas).cache()
    print("Corte analítico (batch) sobre lo capturado por Structured Streaming")
    print("observaciones capturadas: %d | consultas: %d | estaciones vigentes: %d"
          % (todas.count(), todas.select("consulta").distinct().count(), vigentes.count()))
    indicadores = calcular_indicadores(vigentes).cache()
    mostrar(indicadores, "INDICADORES FINALES (CORTE ANALÍTICO)")
    indicadores.coalesce(1).write.mode("overwrite").json(RESULTADOS + "/indicadores")
    comparacion(indicadores).coalesce(1).write.mode("overwrite").json(RESULTADOS + "/comparacion")
    print("\nJSON escrito en", RESULTADOS + "/indicadores")
    spark.stop()
else:
    sys.exit("Modo desconocido: use 'streaming' o 'batch'")
