"""Productor Kafka: estaciones Bicing (Barcelona) desde la API Citybikes.

Consulta periódicamente station_status.json y publica CADA estación como un
mensaje JSON independiente en el tópico propio, usando station_id como clave.
Cada consulta incorpora observaciones nuevas (last_reported cambia cuando la
estación reporta). Muestra la partición y el offset que confirma Kafka para
cada publicación.

Uso (en el anfitrión, con el entorno virtual que tiene requests y kafka-python):
    python productor_citybikes.py                    # 3 consultas, cada 60 s
    python productor_citybikes.py --consultas 0      # sin fin (Ctrl+C para detener)
    python productor_citybikes.py --consultas 5 --intervalo 30

Variables de entorno opcionales:
    KAFKA_BOOTSTRAP_HOST  (por defecto localhost:9092)
    KAFKA_TOPIC           (por defecto bicing_saturacion_Alejotnt)
"""
import argparse
import datetime
import json
import os
import time

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_Alejotnt")


def hora():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")


def consultar_api():
    respuesta = requests.get(URL, timeout=30)
    respuesta.raise_for_status()
    datos = respuesta.json()
    return datos.get("last_updated"), datos.get("data", {}).get("stations", [])


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--consultas", type=int, default=3,
                        help="cantidad de consultas a la API (0 = sin fin)")
    parser.add_argument("--intervalo", type=int, default=60,
                        help="segundos entre consultas")
    args = parser.parse_args()

    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor).encode("utf-8"),
        acks="all",
    )
    print("Broker:", BROKER, "| Tópico:", TOPICO, "| Fuente:", URL)

    numero = 0
    total = 0
    try:
        while args.consultas == 0 or numero < args.consultas:
            numero += 1
            actualizado, estaciones = consultar_api()
            print("\n[%s UTC] Consulta %d: %d estaciones (last_updated=%s)"
                  % (hora(), numero, len(estaciones), actualizado))
            publicadas = 0
            sin_espacios = 0
            for est in estaciones:
                if not est.get("station_id") or est.get("num_docks_available") is None:
                    continue
                mensaje = {
                    "station_id": str(est["station_id"]),
                    "num_bikes_available": est.get("num_bikes_available"),
                    "num_docks_available": est.get("num_docks_available"),
                    "last_reported": est.get("last_reported"),
                    "is_installed": est.get("is_installed"),
                    "is_renting": est.get("is_renting"),
                    "is_returning": est.get("is_returning"),
                    "fecha_consulta": actualizado,
                    "consulta": numero,
                }
                confirmacion = productor.send(
                    TOPICO, key=mensaje["station_id"], value=mensaje
                ).get(timeout=20)
                publicadas += 1
                if mensaje["num_docks_available"] == 0:
                    sin_espacios += 1
                print("[%s] consulta=%d | station_id=%s | bicis=%s | espacios=%s"
                      " | last_reported=%s | particion=%d | offset=%d"
                      % (hora(), numero, mensaje["station_id"],
                         mensaje["num_bikes_available"],
                         mensaje["num_docks_available"],
                         mensaje["last_reported"],
                         confirmacion.partition, confirmacion.offset))
            productor.flush()
            total += publicadas
            print("[%s UTC] Consulta %d publicada: %d mensajes (%d estaciones sin"
                  " espacios en esta consulta). Total acumulado: %d"
                  % (hora(), numero, publicadas, sin_espacios, total))
            if args.consultas == 0 or numero < args.consultas:
                time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario")
    finally:
        productor.flush()
        productor.close()
    print("Publicación finalizada. Consultas: %d | mensajes: %d" % (numero, total))


if __name__ == "__main__":
    main()
