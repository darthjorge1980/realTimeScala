package example5_fs2

import cats.effect.{IO, IOApp, Ref}
import fs2.{Pipe, Stream}
import scala.concurrent.duration._

/**
 * Ejemplo 5: Procesamiento en Tiempo Real con FS2 + Cats Effect
 *
 * FS2 es una librería de streaming funcional pura para Scala.
 * Este ejemplo muestra:
 * 1. Streams infinitos con backpressure automático
 * 2. Pipes (transformaciones componibles)
 * 3. Ventanas de tiempo (windowing)
 * 4. Merge de múltiples streams
 * 5. Estado mutable seguro con Ref
 */
object FS2RealTimeStreaming extends IOApp.Simple {

  // --- Modelo de datos ---
  case class Event(source: String, value: Double, timestamp: Long)
  case class AggregatedMetric(source: String, avg: Double, min: Double, max: Double, count: Int)

  // --- Stream 1: Generador de eventos de CPU ---
  def cpuMetrics: Stream[IO, Event] =
    Stream.awakeEvery[IO](200.millis).zipWithIndex.map { case (_, idx) =>
      val usage = 30.0 + Math.sin(idx.toDouble / 10) * 20 + (Math.random() * 10)
      Event("cpu", usage.min(100).max(0), System.currentTimeMillis())
    }

  // --- Stream 2: Generador de eventos de memoria ---
  def memoryMetrics: Stream[IO, Event] =
    Stream.awakeEvery[IO](500.millis).zipWithIndex.map { case (_, idx) =>
      val usage = 50.0 + Math.cos(idx.toDouble / 8) * 15 + (Math.random() * 5)
      Event("memory", usage.min(100).max(0), System.currentTimeMillis())
    }

  // --- Stream 3: Generador de eventos de disco I/O ---
  def diskIOMetrics: Stream[IO, Event] =
    Stream.awakeEvery[IO](1.second).map { _ =>
      val iops = Math.random() * 500
      Event("disk_io", iops, System.currentTimeMillis())
    }

  // --- Pipe: Filtrar picos (valores > umbral) ---
  def spikeDetector(threshold: Double): Pipe[IO, Event, Event] =
    _.filter(_.value > threshold)

  // --- Pipe: Agregar por ventana de tiempo ---
  def windowedAggregation(windowSize: Int): Pipe[IO, Event, AggregatedMetric] =
    _.groupWithin(windowSize, 3.seconds)
      .filter(_.nonEmpty)
      .map { chunk =>
        val events = chunk.toList
        val grouped = events.groupBy(_.source)
        grouped.values.map { group =>
          val values = group.map(_.value)
          AggregatedMetric(
            source = group.head.source,
            avg = values.sum / values.size,
            min = values.min,
            max = values.max,
            count = values.size
          )
        }
      }
      .flatMap(metrics => Stream.emits(metrics.toSeq))

  // --- Pipe: Formatear para visualización ---
  def formatMetric: Pipe[IO, AggregatedMetric, String] =
    _.map { m =>
      f"📈 ${m.source}%-10s | avg: ${m.avg}%6.1f | min: ${m.min}%6.1f | max: ${m.max}%6.1f | n=${m.count}%3d"
    }

  // --- Pipe: Alerta si el promedio excede límite ---
  def alertOnHigh(limit: Double): Pipe[IO, AggregatedMetric, String] =
    _.filter(_.avg > limit)
      .map(m => s"🔴 ALERTA: ${m.source} promedio ${m.avg.formatted("%.1f")} excede límite de $limit")

  // --- Pipeline principal ---
  def run: IO[Unit] = {
    for {
      // Estado compartido: contador de eventos procesados
      counter <- Ref.of[IO, Long](0)
      alertCount <- Ref.of[IO, Long](0)

      _ <- IO.println("=== Ejemplo 5: Monitoreo de Sistema en Tiempo Real (FS2) ===")
      _ <- IO.println("Streams: CPU (200ms), Memoria (500ms), Disco I/O (1s)")
      _ <- IO.println("Ventana de agregación: 3 segundos\n")

      // Combinar los tres streams de métricas
      combinedStream = cpuMetrics
        .merge(memoryMetrics)
        .merge(diskIOMetrics)

      // Pipeline con bifurcación: métricas + alertas
      pipeline = combinedStream
        .evalTap(_ => counter.update(_ + 1))
        .through(windowedAggregation(15))
        .broadcastThrough(
          // Rama 1: Mostrar métricas formateadas
          formatMetric.andThen(_.evalMap(s => IO.println(s))),
          // Rama 2: Detectar alertas (CPU > 60, Memoria > 70)
          alertOnHigh(60).andThen(_.evalMap { msg =>
            alertCount.update(_ + 1) >> IO.println(msg)
          })
        )

      // Ejecutar por 20 segundos
      _ <- pipeline
        .interruptAfter(20.seconds)
        .compile
        .drain

      // Estadísticas finales
      total <- counter.get
      alerts <- alertCount.get
      _ <- IO.println(s"\n--- Resumen ---")
      _ <- IO.println(s"Total eventos procesados: $total")
      _ <- IO.println(s"Alertas generadas: $alerts")
    } yield ()
  }
}
