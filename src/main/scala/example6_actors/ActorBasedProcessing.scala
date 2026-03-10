package example6_actors

import akka.actor.typed.scaladsl.{AbstractBehavior, ActorContext, Behaviors}
import akka.actor.typed.{ActorRef, ActorSystem, Behavior}
import scala.concurrent.duration._
import scala.util.Random

/**
 * Ejemplo 6: Procesamiento en Tiempo Real con Actores (Akka Typed)
 *
 * Simula un sistema de procesamiento de pedidos en tiempo real con:
 * 1. OrderIngestion   - Recibe pedidos entrantes
 * 2. OrderValidator   - Valida reglas de negocio
 * 3. InventoryChecker - Verifica stock disponible
 * 4. OrderProcessor   - Procesa pedidos aprobados
 * 5. MetricsCollector - Agrega métricas en tiempo real
 *
 * Patrón: Pipeline de actores con message passing
 */

// --- Protocolo de mensajes ---
object OrderProtocol {
  sealed trait Command

  case class NewOrder(id: String, product: String, quantity: Int, price: Double) extends Command
  case class ValidatedOrder(order: NewOrder, isValid: Boolean, reason: String) extends Command
  case class StockChecked(order: NewOrder, inStock: Boolean) extends Command
  case class OrderCompleted(id: String, status: String) extends Command

  // Métricas
  case class RecordMetric(metricType: String, value: Double) extends Command
  case object PrintMetrics extends Command
}

// --- Actor 1: Ingesta de pedidos ---
object OrderIngestion {
  import OrderProtocol._

  def apply(validator: ActorRef[Command], metrics: ActorRef[Command]): Behavior[Command] =
    Behaviors.receive { (context, message) =>
      message match {
        case order: NewOrder =>
          context.log.info(s"📦 Pedido recibido: ${order.id} - ${order.quantity}x ${order.product}")
          metrics ! RecordMetric("orders_received", 1)
          validator ! order
          Behaviors.same

        case _ => Behaviors.unhandled
      }
    }
}

// --- Actor 2: Validador de pedidos ---
object OrderValidator {
  import OrderProtocol._

  def apply(inventoryChecker: ActorRef[Command], metrics: ActorRef[Command]): Behavior[Command] =
    Behaviors.receive { (context, message) =>
      message match {
        case order: NewOrder =>
          // Reglas de validación
          val (isValid, reason) = if (order.quantity <= 0) {
            (false, "Cantidad inválida")
          } else if (order.price <= 0) {
            (false, "Precio inválido")
          } else if (order.quantity > 1000) {
            (false, "Cantidad excede límite")
          } else {
            (true, "OK")
          }

          if (isValid) {
            context.log.info(s"✅ Pedido ${order.id} validado")
            metrics ! RecordMetric("orders_validated", 1)
            inventoryChecker ! order
          } else {
            context.log.warn(s"❌ Pedido ${order.id} rechazado: $reason")
            metrics ! RecordMetric("orders_rejected", 1)
          }
          Behaviors.same

        case _ => Behaviors.unhandled
      }
    }
}

// --- Actor 3: Verificador de inventario ---
object InventoryChecker {
  import OrderProtocol._

  def apply(processor: ActorRef[Command], metrics: ActorRef[Command]): Behavior[Command] =
    Behaviors.setup { context =>
      // Inventario simulado
      var inventory: Map[String, Int] = Map(
        "laptop" -> 50, "mouse" -> 200, "keyboard" -> 150,
        "monitor" -> 30, "headphones" -> 100, "webcam" -> 75
      )

      Behaviors.receiveMessage {
        case order: NewOrder =>
          val available = inventory.getOrElse(order.product, 0)
          if (available >= order.quantity) {
            inventory = inventory.updated(order.product, available - order.quantity)
            context.log.info(s"📦 Stock OK: ${order.product} (quedan ${available - order.quantity})")
            metrics ! RecordMetric("stock_confirmed", 1)
            processor ! order
          } else {
            context.log.warn(s"⚠ Sin stock: ${order.product} (disponible: $available, pedido: ${order.quantity})")
            metrics ! RecordMetric("out_of_stock", 1)
          }
          Behaviors.same

        case _ => Behaviors.unhandled
      }
    }
}

// --- Actor 4: Procesador de pedidos ---
object OrderProcessor {
  import OrderProtocol._

  def apply(metrics: ActorRef[Command]): Behavior[Command] =
    Behaviors.receive { (context, message) =>
      message match {
        case order: NewOrder =>
          val total = order.quantity * order.price
          context.log.info(
            f"💰 Pedido ${order.id} PROCESADO: ${order.quantity}x ${order.product} = $$${total}%.2f"
          )
          metrics ! RecordMetric("orders_completed", 1)
          metrics ! RecordMetric("revenue", total)
          Behaviors.same

        case _ => Behaviors.unhandled
      }
    }
}

// --- Actor 5: Colector de métricas en tiempo real ---
object MetricsCollector {
  import OrderProtocol._

  def apply(): Behavior[Command] = collecting(Map.empty)

  private def collecting(metrics: Map[String, Double]): Behavior[Command] =
    Behaviors.receive { (context, message) =>
      message match {
        case RecordMetric(metricType, value) =>
          val updated = metrics.updated(metricType, metrics.getOrElse(metricType, 0.0) + value)
          collecting(updated)

        case PrintMetrics =>
          context.log.info("═══════════════════════════════════════")
          context.log.info("       📊 MÉTRICAS EN TIEMPO REAL")
          context.log.info("═══════════════════════════════════════")
          metrics.toList.sortBy(_._1).foreach { case (key, value) =>
            val formatted = if (key == "revenue") f"$$$value%.2f" else f"$value%.0f"
            context.log.info(f"  $key%-20s : $formatted")
          }
          context.log.info("═══════════════════════════════════════")
          Behaviors.same

        case _ => Behaviors.unhandled
      }
    }
}

// --- Sistema principal: Orquestador ---
object OrderPipelineSystem {
  import OrderProtocol._

  def apply(): Behavior[Command] =
    Behaviors.setup { context =>
      // Crear pipeline de actores (de atrás hacia adelante)
      val metrics = context.spawn(MetricsCollector(), "metrics")
      val processor = context.spawn(OrderProcessor(metrics), "processor")
      val inventory = context.spawn(InventoryChecker(processor, metrics), "inventory")
      val validator = context.spawn(OrderValidator(inventory, metrics), "validator")
      val ingestion = context.spawn(OrderIngestion(validator, metrics), "ingestion")

      context.log.info("=== Ejemplo 6: Pipeline de Pedidos en Tiempo Real (Actores) ===")
      context.log.info("Simulando pedidos entrantes...\n")

      // Simular pedidos entrantes cada 300ms
      val products = List("laptop", "mouse", "keyboard", "monitor", "headphones", "webcam", "tablet")
      var orderCounter = 0

      import context.executionContext
      implicit val scheduler = context.system.scheduler

      // Timer para generar pedidos
      context.system.scheduler.scheduleWithFixedDelay(0.millis, 300.millis) { () =>
        orderCounter += 1
        val product = products(Random.nextInt(products.size))
        val quantity = Random.nextInt(10) + 1
        val price = (Random.nextDouble() * 500 + 10).formatted("%.2f").toDouble
        ingestion ! NewOrder(s"ORD-$orderCounter", product, quantity, price)
      }

      // Timer para imprimir métricas cada 5 segundos
      context.system.scheduler.scheduleWithFixedDelay(5.seconds, 5.seconds) { () =>
        metrics ! PrintMetrics
      }

      // Timer para detener después de 20 segundos
      context.system.scheduler.scheduleOnce(20.seconds) { () =>
        metrics ! PrintMetrics
        Thread.sleep(1000)
        context.log.info("\n--- Sistema finalizado ---")
        context.system.terminate()
      }

      Behaviors.empty
    }
}

// --- Main ---
object ActorBasedProcessing extends App {
  ActorSystem(OrderPipelineSystem(), "OrderSystem")
}
