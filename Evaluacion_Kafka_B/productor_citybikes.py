import argparse
import json
import time
import requests
from kafka import KafkaProducer

API = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPIC = "bicing_abastecimiento_catalinaamairaajuju-alt"

parser = argparse.ArgumentParser()
parser.add_argument("--cycles", type=int, default=0, help="0 = ejecutar continuamente")
parser.add_argument("--interval", type=int, default=30)
args = parser.parse_args()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

cycle = 0
while args.cycles == 0 or cycle < args.cycles:
    response = requests.get(API, timeout=20)
    response.raise_for_status()
    stations = response.json()["data"]["stations"]
    confirmations = []

    for station in stations:
        record = {
            "station_id": station["station_id"],
            "num_bikes_available": station["num_bikes_available"],
            "num_docks_available": station["num_docks_available"],
            "last_reported": station["last_reported"]
        }
        metadata = producer.send(
            TOPIC,
            key=str(record["station_id"]),
            value=record
        ).get(timeout=20)

        if len(confirmations) < 5:
            confirmations.append(
                f"estación={record['station_id']} partición={metadata.partition} offset={metadata.offset}"
            )

    producer.flush()
    cycle += 1
    print(f"Ciclo {cycle}: estaciones publicadas={len(stations)}")
    for confirmation in confirmations:
        print(confirmation)

    if args.cycles == 0 or cycle < args.cycles:
        time.sleep(args.interval)

producer.close()
