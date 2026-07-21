namespace SimpleProducer.Kafka
{
    public class KafkaSettings
    {
        /// <summary>Comma-separated list of Kafka brokers, e.g. "localhost:9092".</summary>
        public string BootstrapServers { get; set; } = "localhost:9092";

        /// <summary>Topic that messages are produced to.</summary>
        public string Topic { get; set; } = "messages";
    }
}
