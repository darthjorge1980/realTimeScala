# Real-Time Processing en Scala - Ejemplos

Colección de 6 ejemplos que demuestran diferentes enfoques para procesamiento en tiempo real usando Scala.

## Estructura del Proyecto

```
src/main/scala/
├── example1_akka_streams/    Pipeline de sensores IoT (Akka Streams)
├── example2_kafka/           Detección de fraude (Kafka + Akka)
├── example3_spark_streaming/ Análisis de logs (Spark Structured Streaming)
├── example4_websocket/       Servidor WebSocket (Akka HTTP)
├── example5_fs2/             Monitoreo de sistema (FS2 + Cats Effect)
└── example6_actors/          Pipeline de pedidos (Akka Typed Actors)
```

---

## Ejemplo 1: Pipeline de Sensores IoT (Akka Streams)

**Archivo:** `example1_akka_streams/RealTimeSensorPipeline.scala`

Simula sensores IoT generando datos de temperatura cada 100ms. Usa **Akka Streams** con un grafo de procesamiento que incluye:
- **Source**: Genera lecturas simuladas de 5 sensores
- **Broadcast**: Divide el flujo en dos ramas paralelas
- **Rama 1**: Calcula promedios por ventana de 2 segundos
- **Rama 2**: Detecta anomalías (temperatura > 45°C)
- **Merge + Sink**: Unifica resultados y los imprime

**Conceptos clave**: `Source`, `Flow`, `Sink`, `GraphDSL`, `Broadcast`, `Merge`, backpressure.

---

## Ejemplo 2: Detección de Fraude en Tiempo Real (Kafka)

**Archivo:** `example2_kafka/RealTimeKafkaProcessor.scala`

Consume transacciones de un topic Kafka, aplica reglas de detección de fraude y publica alertas en otro topic. Incluye:
- Consumidor Kafka con Akka Streams (Alpakka Kafka)
- Parseo de JSON simplificado
- Reglas de negocio: montos excesivos, transacciones crypto sospechosas
- Productor que envía alertas al topic `fraud-alerts`
- Simulador de transacciones para pruebas

**Requisito**: Kafka broker en `localhost:9092`

---

## Ejemplo 3: Análisis de Logs (Spark Structured Streaming)

**Archivo:** `example3_spark_streaming/SparkStructuredStreaming.scala`

Dos sub-ejemplos:

1. **SparkStructuredStreaming**: Lee logs JSON de un socket TCP, calcula:
   - Conteo de errores por servicio en ventanas deslizantes de 30s
   - Distribución de niveles de log por servicio
   
2. **SparkFileStreaming**: Monitorea un directorio y procesa CSVs nuevos automáticamente.

**Requisito**: Para probar, ejecutar `nc -lk 9999` y enviar JSON:
```json
{"level":"ERROR","service":"api","message":"timeout"}
```

**Conceptos clave**: `readStream`, `window()`, `groupBy`, `Trigger`, watermarking.

---

## Ejemplo 4: Servidor WebSocket en Tiempo Real (Akka HTTP)

**Archivo:** `example4_websocket/RealTimeWebSocket.scala`

Servidor HTTP con tres endpoints WebSocket:

| Endpoint | Descripción |
|----------|-------------|
| `ws://localhost:8080/chat` | Chat broadcast (todos ven todos los mensajes) |
| `ws://localhost:8080/stocks` | Stock ticker en vivo (actualización cada 1s) |
| `ws://localhost:8080/commands` | Procesador de comandos interactivo |

Incluye página HTML con cliente de chat integrado en `http://localhost:8080/`.

**Conceptos clave**: `MergeHub`, `BroadcastHub`, `handleWebSocketMessages`, `Flow`.

---

## Ejemplo 5: Monitoreo de Sistema (FS2 + Cats Effect)

**Archivo:** `example5_fs2/FS2RealTimeStreaming.scala`

Enfoque **puramente funcional** para streaming. Genera métricas de CPU (200ms), memoria (500ms) y disco I/O (1s). Incluye:
- **Pipes** componibles: filtro de picos, agregación por ventana, formato
- **Merge** de tres streams concurrentes
- **broadcastThrough**: bifurcación para métricas y alertas simultáneas
- **Ref**: estado mutable thread-safe (contadores)

**Conceptos clave**: `Stream`, `Pipe`, `merge`, `broadcastThrough`, `Ref`, backpressure funcional.

---

## Ejemplo 6: Pipeline de Pedidos (Akka Typed Actors)

**Archivo:** `example6_actors/ActorBasedProcessing.scala`

Sistema de procesamiento de pedidos con 5 actores especializados:

```
NewOrder → Ingestion → Validator → InventoryChecker → Processor
                                                          ↓
              MetricsCollector ← ← ← ← ← ← ← ← ← ← ← ←
```

- **OrderIngestion**: Recibe pedidos entrantes
- **OrderValidator**: Aplica reglas de negocio
- **InventoryChecker**: Verifica disponibilidad de stock
- **OrderProcessor**: Calcula totales y confirma pedidos
- **MetricsCollector**: Agrega métricas (revenue, contadores) y las imprime cada 5s

**Conceptos clave**: `Behavior`, `ActorRef`, message passing, actor supervision, typed protocols.

---

## Cómo Ejecutar

```bash
# Compilar todo
sbt compile

# Ejecutar un ejemplo específico
sbt "runMain example1_akka_streams.RealTimeSensorPipeline"
sbt "runMain example4_websocket.RealTimeWebSocket"
sbt "runMain example5_fs2.FS2RealTimeStreaming"
sbt "runMain example6_actors.ActorBasedProcessing"

# Spark (requiere spark-submit o configurar dependencias como no-provided)
sbt "runMain example3_spark_streaming.SparkStructuredStreaming"
```

## Comparación de Frameworks

| Framework | Latencia | Throughput | Complejidad | Caso de uso ideal |
|-----------|----------|------------|-------------|-------------------|
| Akka Streams | Muy baja | Alto | Media | Microservicios, pipelines internos |
| Kafka + Akka | Baja | Muy alto | Alta | Event sourcing, sistemas distribuidos |
| Spark Streaming | Media | Muy alto | Media | Big data, analytics por lotes+streaming |
| Akka HTTP WS | Muy baja | Medio | Baja | Comunicación bidireccional cliente-servidor |
| FS2 | Baja | Alto | Media-Alta | Aplicaciones funcionales puras |
| Akka Actors | Muy baja | Alto | Media | Sistemas concurrentes con estado |
