# Evaluación Kafka B: Abastecimiento Bicing

**Estudiante:** Catalina Maira Riveros Auger  
**Fuente:** API Citybikes, sistema Bicing de Barcelona  
**Tópico Kafka:** `bicing_abastecimiento_catalinaamairaajuju-alt`

## Programas y resultados

- `productor_citybikes.py`: consulta la API y publica cada estación como un mensaje JSON en Kafka.
- `procesamiento_spark.py`: lee el tópico mediante Spark Structured Streaming.
- `calculo_indicadores.py`: calcula los indicadores con Spark usando la observación más reciente de cada estación.
- `resultados/indicadores.json`: resultado generado por Spark.

## Ejecución

Iniciar el productor:

    ~/kafka_usgs/.venv/bin/python Evaluacion_Kafka_B/productor_citybikes.py --interval 30

Ejecutar el procesamiento Spark desde el contenedor `spark-master` con el conector Kafka para Spark 2.4.0.

## Dashboard

https://datastudio.google.com/reporting/0b24b7b0-ac68-48ae-ad6d-1ab98219ea37
