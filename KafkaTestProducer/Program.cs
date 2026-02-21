using System.Text.Json;
using Confluent.Kafka;

static string Arg(string[] args, string name, string defaultValue)
{
    for (int i = 0; i < args.Length - 1; i++)
        if (args[i].Equals(name, StringComparison.OrdinalIgnoreCase))
            return args[i + 1];
    return defaultValue;
}

var bootstrap = Arg(args, "--bootstrap", "localhost:9092");
var topic = Arg(args, "--topic", "transaction-input");
var countStr = Arg(args, "--count", "30");
var delayMsStr = Arg(args, "--delayMs", "0");

if (!int.TryParse(countStr, out var count) || count <= 0) count = 30;
if (!int.TryParse(delayMsStr, out var delayMs) || delayMs < 0) delayMs = 0;

var config = new ProducerConfig
{
    BootstrapServers = bootstrap,
    Acks = Acks.All,
    EnableIdempotence = true,
    MessageTimeoutMs = 10000
};

using var producer = new ProducerBuilder<string, string>(config).Build();

Console.WriteLine($"Producing {count} messages to topic '{topic}' on {bootstrap} ...");

for (int i = 1; i <= count; i++)
{
    var txnId = $"BATCH-{DateTime.UtcNow:yyyyMMddHHmmss}-{i:000}";
    var payload = new
    {
        transactionId = txnId,
        customerId = "CUST-123",
        amount = 500.0,
        currency = "USD",
        merchantId = "M1",
        timestamp = DateTime.UtcNow.ToString("O")
    };

    var json = JsonSerializer.Serialize(payload);

    try
    {
        var delivery = await producer.ProduceAsync(
            topic,
            new Message<string, string>
            {
                Key = txnId,  
                Value = json
            });

        Console.WriteLine($"[{i:00}] Sent {txnId} -> partition {delivery.Partition.Value}, offset {delivery.Offset.Value}");
    }
    catch (ProduceException<string, string> ex)
    {
        Console.WriteLine($"[{i:00}] FAILED {txnId}: {ex.Error.Reason}");
    }

    if (delayMs > 0) await Task.Delay(delayMs);
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("Done.");