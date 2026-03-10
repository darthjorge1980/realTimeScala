package example2_kafka

import akka.actor.ActorSystem
import akka.kafka.scaladsl.{Consumer, Producer}
import akka.kafka.{ConsumerSettings, ProducerSettings, Subscriptions}
import akka.stream.scaladsl.{Flow, Sink, Source}
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._

/**
 * Ejemplo 2: Procesamiento en Tiempo Real con Apache Kafka + Akka Streams
 *
 * Este ejemplo muestra cómo:
 * 1. Consumir mensajes de un topic de Kafka en tiempo real
 * 2. Transformar y enriquecer los datos
 * 3. Filtrar eventos relevantes
 * 4. Publicar resultados en otro topic
 *
 * Requiere un broker de Kafka corriendo en localhost:9092
 */
object RealTimeKafkaProcessor extends App {

  implicit val system: ActorSystem = ActorSystem("KafkaProcessor")
  implicit val ec: ExecutionContext = system.dispatcher

  // --- Modelo de datos ---
  case class Transaction(id: String, userId: String, amount: Double, category: String)
  case class FraudAlert(transactionId: String, userId: String, reason: String)

  // --- Configuración del consumidor Kafka ---
  val consumerSettings: ConsumerSettings[String, String] =
    ConsumerSettings(system, new StringDeserializer, new StringDeserializer)
      .withBootstrapServers("localhost:9092")
      .withGroupId("fraud-detection-group")
      .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")

  // --- Configuración del productor Kafka ---
  val producerSettings: ProducerSettings[String, String] =
    ProducerSettings(system, new StringSerializer, new StringSerializer)
      .withBootstrapServers("localhost:9092")

  // --- Parsear mensaje JSON (simplificado) ---
  def parseTransaction(json: String): Option[Transaction] = {
    try {
      // Parseo simple sin dependencia externa
      val fields = json.stripPrefix("{").stripSuffix("}")
        .split(",").map(_.split(":").map(_.trim.stripPrefix("\"").stripSuffix("\"")))
        .collect { case Array(k, v) => k -> v }.toMap
      Some(Transaction(
        id = fields.getOrElse("id", "unknown"),
        userId = fields.getOrElse("userId", "unknown"),
        amount = fields.getOrElse("amount", "0").toDouble,
        category = fields.getOrElse("category", "other")
      ))
    } catch {
      case _: Exception => None
    }
  }

  // --- Reglas de detección de fraude ---
  def detectFraud(tx: Transaction): Option[FraudAlert] = {
    if (tx.amount > 10000) {
      Some(FraudAlert(tx.id, tx.userId, s"Monto excesivo: ${tx.amount}"))
    } else if (tx.category == "crypto" && tx.amount > 5000) {
      Some(FraudAlert(tx.id, tx.userId, s"Transacción crypto sospechosa: ${tx.amount}"))
    } else {
      None
    }
  }

  // --- Pipeline de procesamiento ---
  val kafkaPipeline =
    Consumer
      .plainSource(consumerSettings, Subscriptions.topics("transactions"))
      .map(record => record.value())
      .map(parseTransaction)
      .collect { case Some(tx) => tx }           // Solo transacciones válidas
      .map { tx =>
        println(s"📥 Recibida: ${tx.id} | Usuario: ${tx.userId} | Monto: $$${tx.amount}")
        tx
      }
      .map(detectFraud)                            // Aplicar reglas de fraude
      .collect { case Some(alert) => alert }       // Solo fraudes detectados
      .map { alert =>
        println(s"🚨 FRAUDE DETECTADO: ${alert.reason} (usuario: ${alert.userId})")
        new ProducerRecord[String, String](
          "fraud-alerts",
          alert.transactionId,
          s"""{"transactionId":"${alert.transactionId}","userId":"${alert.userId}","reason":"${alert.reason}"}"""
        )
      }
      .runWith(Producer.plainSink(producerSettings))

  println("=== Ejemplo 2: Detección de Fraude en Tiempo Real (Kafka) ===")
  println("Escuchando transacciones en topic 'transactions'... (Ctrl+C para detener)\n")

  kafkaPipeline.onComplete { result =>
    println(s"Pipeline finalizado: $result")
    system.terminate()
  }
}

/**
 * Productor de datos de prueba para simular transacciones
 * (Ejecutar si quieres generar datos de prueba)
 */
object TransactionSimulator extends App {

  implicit val system: ActorSystem = ActorSystem("Simulator")
  implicit val ec: ExecutionContext = system.dispatcher

  val producerSettings: ProducerSettings[String, String] =
    ProducerSettings(system, new StringSerializer, new StringSerializer)
      .withBootstrapServers("localhost:9092")

  import scala.util.Random

  val categories = List("retail", "food", "travel", "crypto", "electronics")
  var counter = 0

  Source.tick(0.millis, 500.millis, ())
    .map { _ =>
      counter += 1
      val amount = if (Random.nextDouble() > 0.9) Random.nextInt(20000) + 5000 else Random.nextInt(500) + 10
      val category = categories(Random.nextInt(categories.size))
      val json = s"""{"id":"tx-$counter","userId":"user-${Random.nextInt(100)}","amount":$amount,"category":"$category"}"""
      new ProducerRecord[String, String]("transactions", s"tx-$counter", json)
    }
    .runWith(Producer.plainSink(producerSettings))

  println("=== Simulador de Transacciones ===")
  println("Generando transacciones cada 500ms...")
}
