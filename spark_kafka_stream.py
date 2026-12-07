## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = (
        SparkSession.builder.appName("KafkaToSparkStreaming")
        .master("local[*]")
        # Kafka connector needed by Spark to communicate with the broker.
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # TODO 3: Define Kafka connection parameters
    kafka_bootstrap_servers = "localhost:9092"
    kafka_topic = "transactions"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    print(f"Is a streaming DataFrame: {kafka_df.isStreaming}")
    kafka_df.printSchema()

    # TODO 6: Convert the Kafka message value from bytes to string
    messages_df = kafka_df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

    # TODO 7: Apply a simple transformation
    # Drop null/empty messages: the same filter would also work on a batch DataFrame.
    events_df = messages_df.filter(
        col("value").isNotNull() & (trim(col("value")) != "")
    )

    # TODO 8: Write the streaming output
    query = (
        events_df.writeStream.outputMode("append")
        .format("console")
        .option("truncate", False)
        .start()
    )

    # TODO 9: Keep the streaming query running
    print(f"Streaming query started with id: {query.id}")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("Streaming query interrupted by the user.")
    finally:
        # TODO 10: Gracefully stop the Spark session
        query.stop()
        spark.stop()
        print("Spark session stopped.")



if __name__ == "__main__":
    main()
