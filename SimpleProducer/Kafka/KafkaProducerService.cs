using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace SimpleProducer.Kafka
{
    public interface IKafkaProducerService
    {
        Task<DeliveryResult<Null, string>> ProduceAsync(string message, CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Wraps a single long-lived <see cref="IProducer{TKey,TValue}"/>. The Confluent client is
    /// thread-safe and expensive to create, so it is registered as a singleton and reused for
    /// every request.
    /// </summary>
    public sealed class KafkaProducerService : IKafkaProducerService, IDisposable
    {
        private readonly IProducer<Null, string> _producer;
        private readonly string _topic;

        public KafkaProducerService(IOptions<KafkaSettings> options)
        {
            var settings = options.Value;
            _topic = settings.Topic;

            var config = new ProducerConfig
            {
                BootstrapServers = settings.BootstrapServers
            };

            _producer = new ProducerBuilder<Null, string>(config).Build();
        }

        public Task<DeliveryResult<Null, string>> ProduceAsync(string message, CancellationToken cancellationToken = default)
        {
            return _producer.ProduceAsync(_topic, new Message<Null, string> { Value = message }, cancellationToken);
        }

        public void Dispose()
        {
            // Flush any in-flight messages before shutdown.
            _producer.Flush(TimeSpan.FromSeconds(5));
            _producer.Dispose();
        }
    }
}
