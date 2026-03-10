package example4_websocket

import akka.actor.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model.ws.{Message, TextMessage}
import akka.http.scaladsl.server.Directives._
import akka.stream.scaladsl.{BroadcastHub, Flow, Keep, MergeHub, Sink, Source}
import akka.stream.{DelayOverflowStrategy, OverflowStrategy}
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._
import scala.util.{Failure, Random, Success}

/**
 * Ejemplo 4: Servidor WebSocket en Tiempo Real con Akka HTTP
 *
 * Implementa:
 * 1. WebSocket para chat en tiempo real (broadcast a todos los clientes)
 * 2. WebSocket para datos de mercado (stock tickers) en streaming
 * 3. WebSocket con eco + procesamiento de comandos
 *
 * Conectar desde browser: new WebSocket("ws://localhost:8080/chat")
 */
object RealTimeWebSocket extends App {

  implicit val system: ActorSystem = ActorSystem("WebSocketServer")
  implicit val ec: ExecutionContext = system.dispatcher

  // ==========================================
  // Canal 1: Chat en tiempo real (broadcast)
  // ==========================================

  // MergeHub + BroadcastHub = chat room donde todos ven todos los mensajes
  val (chatSink, chatSource) =
    MergeHub.source[String](perProducerBufferSize = 16)
      .toMat(BroadcastHub.sink[String](bufferSize = 256))(Keep.both)
      .run()

  // Descartar mensajes si no hay suscriptores
  chatSource.runWith(Sink.ignore)

  def chatFlow: Flow[Message, Message, _] =
    Flow[Message]
      .collect { case TextMessage.Strict(text) => text }
      .map { msg =>
        val timestamp = java.time.LocalTime.now().toString.take(8)
        s"[$timestamp] $msg"
      }
      .via(Flow.fromSinkAndSource(
        Flow[String].to(chatSink),
        chatSource
      ))
      .map[Message](TextMessage(_))

  // ==========================================
  // Canal 2: Stock Ticker en tiempo real
  // ==========================================

  case class StockPrice(symbol: String, price: Double, change: Double)

  val stocks = List("AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA")
  val basePrices = Map(
    "AAPL" -> 185.0, "GOOGL" -> 140.0, "MSFT" -> 380.0,
    "AMZN" -> 175.0, "TSLA" -> 240.0, "NVDA" -> 800.0
  )

  val stockSource: Source[String, _] =
    Source.tick(0.millis, 1.second, ())
      .map { _ =>
        stocks.map { symbol =>
          val base = basePrices(symbol)
          val change = (Random.nextGaussian() * 2).formatted("%.2f").toDouble
          val price = (base + Random.nextGaussian() * 10).formatted("%.2f")
          s"""{"symbol":"$symbol","price":$price,"change":$change}"""
        }.mkString("[", ",", "]")
      }

  def stockTickerFlow: Flow[Message, Message, _] =
    Flow[Message]
      .collect { case TextMessage.Strict(text) => text }
      .merge(Source.single("subscribed"))  // Confirmar suscripción
      .flatMapConcat {
        case "subscribe" => stockSource
        case other => Source.single(s"""{"status":"unknown command: $other"}""")
      }
      .map[Message](TextMessage(_))

  // ==========================================
  // Canal 3: Procesador de comandos interactivo
  // ==========================================

  def commandFlow: Flow[Message, Message, _] =
    Flow[Message]
      .collect { case TextMessage.Strict(text) => text }
      .map { command =>
        command.toLowerCase.trim match {
          case "time" =>
            s"""{"response":"${java.time.LocalDateTime.now()}"}"""
          case "random" =>
            s"""{"response":${Random.nextInt(1000)}}"""
          case s if s.startsWith("echo ") =>
            s"""{"echo":"${s.drop(5)}"}"""
          case "stats" =>
            val runtime = Runtime.getRuntime
            val mb = 1024 * 1024
            s"""{"memory_used":${(runtime.totalMemory() - runtime.freeMemory()) / mb},"memory_max":${runtime.maxMemory() / mb},"processors":${runtime.availableProcessors()}}"""
          case "help" =>
            s"""{"commands":["time","random","echo <text>","stats","help"]}"""
          case other =>
            s"""{"error":"Comando desconocido: $other","hint":"Escribe 'help' para ver comandos disponibles"}"""
        }
      }
      .map[Message](TextMessage(_))

  // ==========================================
  // Rutas HTTP + WebSocket
  // ==========================================

  val route =
    concat(
      path("chat") {
        handleWebSocketMessages(chatFlow)
      },
      path("stocks") {
        handleWebSocketMessages(stockTickerFlow)
      },
      path("commands") {
        handleWebSocketMessages(commandFlow)
      },
      pathEndOrSingleSlash {
        complete(
          akka.http.scaladsl.model.HttpEntity(
            akka.http.scaladsl.model.ContentTypes.`text/html(UTF-8)`,
            """
            |<html><head><title>Real-Time WebSocket Demo</title></head>
            |<body>
            |<h1>WebSocket Endpoints</h1>
            |<ul>
            |  <li><b>ws://localhost:8080/chat</b> - Chat en tiempo real</li>
            |  <li><b>ws://localhost:8080/stocks</b> - Stock ticker en vivo</li>
            |  <li><b>ws://localhost:8080/commands</b> - Procesador de comandos</li>
            |</ul>
            |<h2>Chat Test</h2>
            |<div id="chat" style="height:200px;overflow:auto;border:1px solid #ccc;padding:10px;"></div>
            |<input id="msg" type="text" placeholder="Escribe un mensaje..."/>
            |<button onclick="send()">Enviar</button>
            |<script>
            |var ws = new WebSocket("ws://localhost:8080/chat");
            |ws.onmessage = function(e) {
            |  document.getElementById("chat").innerHTML += "<p>" + e.data + "</p>";
            |};
            |function send() {
            |  var input = document.getElementById("msg");
            |  ws.send(input.value);
            |  input.value = "";
            |}
            |</script>
            |</body></html>
            """.stripMargin
          )
        )
      }
    )

  // --- Iniciar servidor ---
  val binding = Http().newServerAt("localhost", 8080).bind(route)

  binding.onComplete {
    case Success(b) =>
      println("=== Ejemplo 4: Servidor WebSocket en Tiempo Real ===")
      println(s"Servidor corriendo en http://localhost:8080")
      println("Endpoints WebSocket:")
      println("  ws://localhost:8080/chat     - Chat broadcast")
      println("  ws://localhost:8080/stocks   - Stock ticker")
      println("  ws://localhost:8080/commands - Comandos interactivos")
      println("\nPresiona Ctrl+C para detener")
    case Failure(ex) =>
      println(s"Error al iniciar servidor: ${ex.getMessage}")
      system.terminate()
  }
}
