package example1_akka_streams

import akka.actor.ActorSystem
import akka.stream._
import akka.stream.scaladsl._
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Random

/**
 * Ejemplo 1: Pipeline de procesamiento en tiempo real con Akka Streams
 *
 * Simula un flujo de datos de sensores IoT que:
 * 1. Genera lecturas de temperatura cada 100ms
 * 2. Filtra lecturas anómalas (> 45°C)
 * 3. Calcula promedios por ventanas de tiempo
 * 4. Emite alertas cuando se detectan anomalías
 */
object RealTimeSensorPipeline extends App {

  implicit val system: ActorSystem = ActorSystem("SensorPipeline")
  implicit val ec: ExecutionContext = system.dispatcher

  // --- Modelo de datos ---
  case class SensorReading(sensorId: String, temperature: Double, timestamp: Long)
  case class Alert(sensorId: String, avgTemp: Double, message: String)

  // --- Source: Genera lecturas de sensores simuladas ---
  val sensorSource: Source[SensorReading, _] =
    Source.tick(0.millis, 100.millis, ())
      .map { _ =>
        val sensorId = s"sensor-${Random.nextInt(5) + 1}"
        val temp = 20.0 + Random.nextGaussian() * 15.0
        SensorReading(sensorId, temp, System.currentTimeMillis())
      }

  // --- Flow: Filtrar solo lecturas válidas (entre -10 y 80 grados) ---
  val validateFlow: Flow[SensorReading, SensorReading, _] =
    Flow[SensorReading].filter(r => r.temperature >= -10 && r.temperature <= 80)

  // --- Flow: Detectar anomalías (temperatura > 45°C) ---
  val anomalyDetector: Flow[SensorReading, Alert, _] =
    Flow[SensorReading]
      .filter(_.temperature > 45.0)
      .map(r => Alert(r.sensorId, r.temperature, s"⚠ ALERTA: ${r.sensorId} reporta ${r.temperature.formatted("%.1f")}°C"))

  // --- Flow: Agrupar por ventana de tiempo (cada 2 segundos) ---
  val windowedAverage: Flow[SensorReading, String, _] =
    Flow[SensorReading]
      .groupedWithin(20, 2.seconds)
      .map { batch =>
        val grouped = batch.groupBy(_.sensorId)
        grouped.map { case (id, readings) =>
          val avg = readings.map(_.temperature).sum / readings.size
          s"📊 Promedio $id: ${avg.formatted("%.2f")}°C (${readings.size} lecturas)"
        }.mkString("\n")
      }

  // --- Sink: Imprimir resultados ---
  val printSink: Sink[String, Future[akka.Done]] =
    Sink.foreach[String](println)

  // --- Ejecutar el pipeline con broadcast (fan-out) ---
  val graph = RunnableGraph.fromGraph(GraphDSL.create(printSink) { implicit builder => sink =>
    import GraphDSL.Implicits._

    val broadcast = builder.add(Broadcast[SensorReading](2))
    val merge = builder.add(Merge[String](2))

    // Rama 1: Promedios por ventana
    val avgFlow = builder.add(windowedAverage)

    // Rama 2: Alertas de anomalías
    val alertFlow = builder.add(
      anomalyDetector.map(a => a.message)
    )

    sensorSource ~> validateFlow ~> broadcast
    broadcast.out(0) ~> avgFlow ~> merge
    broadcast.out(1) ~> alertFlow ~> merge
    merge ~> sink

    ClosedShape
  })

  println("=== Ejemplo 1: Pipeline de Sensores en Tiempo Real (Akka Streams) ===")
  println("Procesando datos de sensores... (Ctrl+C para detener)\n")

  graph.run()

  // Detener después de 15 segundos para demo
  system.scheduler.scheduleOnce(15.seconds) {
    println("\n--- Pipeline finalizado ---")
    system.terminate()
  }
}
