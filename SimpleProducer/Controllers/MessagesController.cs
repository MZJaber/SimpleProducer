using Microsoft.AspNetCore.Mvc;
using SimpleProducer.Kafka;

namespace SimpleProducer.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class MessagesController : ControllerBase
    {
        private readonly IKafkaProducerService _producer;
        private readonly ILogger<MessagesController> _logger;

        public MessagesController(IKafkaProducerService producer, ILogger<MessagesController> logger)
        {
            _producer = producer;
            _logger = logger;
        }

        /// <summary>Sends a plain-text message to Kafka.</summary>
        [HttpPost]
        public async Task<IActionResult> Send([FromBody] string message, CancellationToken cancellationToken)
        {
            if (string.IsNullOrWhiteSpace(message))
            {
                return BadRequest("Message must not be empty.");
            }

            try
            {
                var result = await _producer.ProduceAsync(message, cancellationToken);
                _logger.LogInformation("Produced message to {TopicPartitionOffset}", result.TopicPartitionOffset);

                return Ok(new
                {
                    topic = result.Topic,
                    partition = result.Partition.Value,
                    offset = result.Offset.Value
                });
            }
            catch (Confluent.Kafka.ProduceException<Confluent.Kafka.Null, string> ex)
            {
                _logger.LogError(ex, "Failed to produce message to Kafka");
                return StatusCode(StatusCodes.Status502BadGateway, $"Failed to send message: {ex.Error.Reason}");
            }
        }
    }
}
