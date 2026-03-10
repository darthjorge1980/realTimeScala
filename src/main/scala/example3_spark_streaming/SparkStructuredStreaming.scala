package example3_spark_streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

/**
 * Ejemplo 3: Procesamiento en Tiempo Real con Spark Structured Streaming
 *
 * Este ejemplo muestra:
 * 1. Lectura de datos en streaming desde un socket TCP
 * 2. Parsing y transformación de JSON en tiempo real
 * 3. Agregaciones por ventanas de tiempo (windowed aggregations)
 * 4. Escritura de resultados en consola (o cualquier sink)
 *
 * Para probar: ejecutar `nc -lk 9999` en terminal y enviar JSON línea por línea
 */
object SparkStructuredStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("RealTimeLogAnalyzer")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    println("=== Ejemplo 3: Análisis de Logs en Tiempo Real (Spark Structured Streaming) ===")
    println("Conectando a socket localhost:9999...")
    println("Envía JSON como: {\"level\":\"ERROR\",\"service\":\"api\",\"message\":\"timeout\"}\n")

    // --- Schema de los logs ---
    val logSchema = new StructType()
      .add("level", StringType)
      .add("service", StringType)
      .add("message", StringType)
      .add("timestamp", TimestampType)

    // --- Source: Leer de socket TCP ---
    val rawStream = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()

    // --- Transformación: Parsear JSON y agregar timestamp ---
    val parsedLogs = rawStream
      .select(from_json($"value", logSchema).as("log"))
      .select(
        $"log.level".as("level"),
        $"log.service".as("service"),
        $"log.message".as("message"),
        coalesce($"log.timestamp", current_timestamp()).as("event_time")
      )
      .filter($"level".isNotNull)

    // --- Query 1: Conteo de errores por servicio en ventanas de 30 segundos ---
    val errorsByService = parsedLogs
      .filter($"level" === "ERROR")
      .groupBy(
        window($"event_time", "30 seconds", "10 seconds"),
        $"service"
      )
      .agg(
        count("*").as("error_count"),
        collect_list($"message").as("error_messages")
      )
      .select(
        $"window.start".as("window_start"),
        $"window.end".as("window_end"),
        $"service",
        $"error_count",
        $"error_messages"
      )

    // --- Query 2: Distribución de niveles de log por servicio ---
    val logDistribution = parsedLogs
      .groupBy($"service", $"level")
      .count()

    // --- Ejecutar Query 1: Errores por ventana ---
    val errorsQuery = errorsByService.writeStream
      .outputMode("update")
      .format("console")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .option("truncate", "false")
      .queryName("errors_by_service")
      .start()

    // --- Ejecutar Query 2: Distribución de logs ---
    val distributionQuery = logDistribution.writeStream
      .outputMode("complete")
      .format("console")
      .trigger(Trigger.ProcessingTime("15 seconds"))
      .queryName("log_distribution")
      .start()

    println("Queries de streaming activas. Esperando datos...\n")

    // Esperar terminación
    spark.streams.awaitAnyTermination()
  }
}

/**
 * Ejemplo adicional: Lectura desde archivos CSV en tiempo real
 * (Spark monitorea un directorio y procesa archivos nuevos)
 */
object SparkFileStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("FileStreamProcessor")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val inputDir = args.headOption.getOrElse("data/input")

    println(s"=== Monitoreando directorio: $inputDir ===")

    // Schema para datos de ventas
    val salesSchema = new StructType()
      .add("product", StringType)
      .add("quantity", IntegerType)
      .add("price", DoubleType)
      .add("store", StringType)

    // Leer CSVs nuevos del directorio
    val salesStream = spark.readStream
      .schema(salesSchema)
      .option("header", "true")
      .csv(inputDir)

    // Calcular totales por producto
    val totals = salesStream
      .withColumn("total", $"quantity" * $"price")
      .groupBy($"product", $"store")
      .agg(
        sum("total").as("revenue"),
        sum("quantity").as("units_sold")
      )
      .orderBy($"revenue".desc)

    // Escribir a consola
    totals.writeStream
      .outputMode("complete")
      .format("console")
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()
      .awaitTermination()
  }
}
