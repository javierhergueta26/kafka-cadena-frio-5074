# Migración de ingestión batch a Event Streaming con Apache Kafka 4.0 (KRaft)

* **Ciclo:** Curso de Especialización en Inteligencia Artificial y Big Data (RD 279/2021)
* **Módulo:** 5074 – Sistemas de Big Data
* **Caso de uso:** FríoSur Logística S. L. (Monitorización de cadena de frío en tiempo real)
* **Tecnologías:** Apache Kafka 4.0.0 (KRaft), Docker Compose, Python 3 (`kafka-python-ng`)

---

## 1. Estructura del repositorio

```text
kafka-cadena-frio-5074/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── src/
│   ├── productor_frio.py
│   └── consumidor_alertas.py
└── evidencias/
    ├── E1_topic_describe.png
    ├── E2_productor_salida.txt
    ├── E3A_group_antes_fallo.png
    ├── E3B_group_despues_fallo.png
    └── alertas_detectadas.log
```

---

## 2. Instrucciones para reproducir el entorno

### Prerrequisitos
* Docker Desktop (o Docker Engine + Docker Compose v2) activo.
* Python 3.10 o superior con soporte para entornos virtuales (`venv`).

### Paso 1: Despliegue de Kafka 4.0 (KRaft) y creación del Topic
1. Levantar el bróker en modo combinado (`broker,controller`) sin ZooKeeper:
   ```powershell
   docker compose up -d
   ```
2. Verificar que el clúster ha arrancado sin errores:
   ```powershell
   docker logs kafka-kraft-5074
   ```
3. Crear el topic `telemetria-frio` con 3 particiones y factor de replicación 1:
   ```powershell
   docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-topics.sh `
     --bootstrap-server localhost:9092 `
     --create --topic telemetria-frio --partitions 3 --replication-factor 1
   ```

### Paso 2: Configuración del entorno Python
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Paso 3: Ejecución de consumidores, productor y prueba de reequilibrio
1. Abrir **dos terminales** (Consumidor A y Consumidor B) con `(venv)` activo y ejecutar en ambas:
   ```powershell
   python src/consumidor_alertas.py
   ```
2. En una **tercera terminal**, comprobar el reparto inicial de particiones en el grupo `grupo-alertas-frio` (**E3-A**):
   ```powershell
   docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-consumer-groups.sh `
     --bootstrap-server localhost:9092 `
     --describe --group grupo-alertas-frio
   ```
3. En la tercera terminal, iniciar la emisión de telemetría (60 eventos, 4 camiones, 8 anomalías `> -18.0 °C`):
   ```powershell
   python src/productor_frio.py
   ```
4. A mitad de ejecución (envíos 25–30), detener bruscamente uno de los consumidores con `Ctrl + C`. Al finalizar el productor (**E2**), volver a ejecutar el comando `--describe` sobre `grupo-alertas-frio` (**E3-B**) y verificar el fichero `evidencias/alertas_detectadas.log` (**E4**).

---

## 3. Validación de evidencias e integridad de datos

| Evidencia | Archivo | Verificación técnica |
| :--- | :--- | :--- |
| **E1** | `evidencias/E1_topic_describe.png` | Topic `telemetria-frio` operativo con 3 particiones (`0`, `1`, `2`), `Leader: 1` y `Replicas: 1`. |
| **E2** | `evidencias/E2_productor_salida.txt` | 60 eventos enviados con `acks="all"` y enrutamiento determinista por clave (`CAM-01` → P2, `CAM-02` → P1, `CAM-03` → P0, `CAM-04` → P1), inyectando **8 anomalías**. |
| **E3-A** | `evidencias/E3A_group_antes_fallo.png` | Dos `CONSUMER-ID` distintos activos dentro de `grupo-alertas-frio` repartiendo las 3 particiones (2 particiones en una instancia y 1 en la otra). |
| **E3-B** | `evidencias/E3B_group_despues_fallo.png` | Tras el *Rebalance*, un único `CONSUMER-ID` asume las 3 particiones. El `CURRENT-OFFSET` iguala al `LOG-END-OFFSET` en todas ellas (`15 + 15 + 30 = 60` mensajes) con **`LAG = 0`**, confirmando cero mensajes pendientes. |
| **E4** | `evidencias/alertas_detectadas.log` | Persistencia en disco con `flush()` previa a `consumer.commit()` (*at-least-once*). Contiene exactamente **8 alertas**, coincidiendo al 100 % con las emitidas en E2 sin pérdidas ni duplicados. |

---

## 4. Análisis Arquitectónico (Fase 4)

### 4.1. HDFS frente a Kafka: Solución al *Small Files Problem*
En Apache HDFS, el **NameNode** almacena íntegramente en memoria RAM el árbol de directorios y los metadatos de cada fichero y bloque del sistema [2]. El modelo heredado de FríoSur Logística —donde cada camión volcaba un pequeño CSV por minuto— generaba miles de ficheros diminutos diarios que saturaban la memoria del NameNode y degradaban el rendimiento global del clúster (*Small Files Problem*) [2].

Al introducir **Apache Kafka 4.0** como capa frontal de ingestión, los eventos de telemetría dejan de crear ficheros individuales y pasan a escribirse de forma secuencial en particiones estructuradas como registros de solo adición (*append-only commit logs*) en disco [1]. Esto desacopla la captura en tiempo real del almacenamiento analítico: Kafka absorbe miles de mensajes por segundo con una sobrecarga mínima de metadatos y permite que consumidores posteriores agrupen los eventos en lotes grandes y columnares (como Apache Parquet) antes de escribirlos en HDFS.

### 4.2. Claves de particionado y paralelismo en Consumer Groups
* **Impacto de eliminar el parámetro `key`:** Apache Kafka garantiza el orden estricto de los mensajes **únicamente dentro de una misma partición**, nunca entre particiones distintas [1]. Si se omitiera `key=vehiculo` en `producer.send()`, el productor repartiría los mensajes entre las 3 particiones mediante *Sticky Partitioning* / *Round-Robin*. Como resultado, lecturas consecutivas de un mismo camión caerían en particiones distintas y serían procesadas de forma asíncrona por distintos consumidores, perdiendo la trazabilidad cronológica de la temperatura de cada vehículo.
* **Papel de una 4.ª instancia en `grupo-alertas-frio`:** En Kafka, la unidad mínima de paralelismo dentro de un *Consumer Group* es la **partición** (una partición solo puede ser consumida por una instancia del mismo grupo a la vez) [1]. Al mantener 3 particiones y conectar 4 consumidores al mismo grupo, 3 instancias recibirán 1 partición cada una y la **4.ª instancia quedará inactiva (*idle / standby*)** sin procesar eventos, actuando como nodo de reserva en caliente (*hot failover*) listo para asumir una partición de inmediato si alguna de las otras tres falla.

### 4.3. Puente hacia Apache Spark Structured Streaming (Red Docker)
Para que un contenedor de Apache Spark conectado a la red interna de Docker consuma desde `kafka:9092` mientras los clientes locales del equipo anfitrión mantienen el acceso por `localhost:9092`, se deben configurar **dos *listeners* diferenciados** (uno interno para contenedores Docker y otro externo para el *host*) en `docker-compose.yml` [1]:

```yaml
ports:
  - "9092:29092"
environment:
  KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:29092,CONTROLLER://:9093
  KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

De este modo, los contenedores en la misma red Docker resuelven el nombre de servicio `kafka:9092` a través del *listener* `INTERNAL`, mientras que las conexiones locales desde `localhost:9092` se redirigen al puerto `29092` del contenedor mediante el *listener* `EXTERNAL` sin colisiones de puertos ni errores de resolución DNS.

---

## 5. Referencias

* [1] Apache Software Foundation, "Apache Kafka Documentation," Apache Kafka. [En línea]. Disponible en: https://kafka.apache.org/documentation/
* [2] Apache Software Foundation, "HDFS Architecture Guide," Apache Hadoop Documentation. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html