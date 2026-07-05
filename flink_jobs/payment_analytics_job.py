from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
import json


def payment_analytics_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)  # Set parallelism for local testing

    # 1. Define Kafka Source
    # ------------------------------------------------------------
    kafka_source = KafkaSource.builder().set_bootstrap_servers("kafka:29092").set_topics("payment-events").set_group_id("flink-payment-consumer-group").set_starting_offsets_initializer(KafkaOffsetsInitializer.latest()).set_value_deserializer(SimpleStringSchema()).build()

    # 2. Create DataStream from Kafka
    # ------------------------------------------------------------
    # The stream will contain raw JSON strings from Kafka
    data_stream = env.from_source(
        kafka_source,
        watermark_strategy=None,  # No watermark strategy for now, raw stream
        source_name="Kafka Payment Source",
        type_info=Types.STRING()
    )

    # 3. Process the stream (deserialize and print)
    # ------------------------------------------------------------
    # Deserialize JSON string to Python dict and print
    data_stream.map(lambda x: json.loads(x), type_info=Types.MAP(Types.STRING(), Types.STRING())) \
               .print()

    # Execute the Flink job
    env.execute("Payment Analytics Kafka Consumer")


if __name__ == "__main__":
    payment_analytics_job()
