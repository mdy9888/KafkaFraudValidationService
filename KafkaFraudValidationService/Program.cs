using KafkaFraudValidationService;
using KafkaFraudValidationService.Consumers;
using KafkaFraudValidationService.Contracts;
using KafkaFraudValidationService.Services;
using MassTransit;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.ConfigureHttpClientDefaults(_ => { });

builder.Services.AddHttpClient<IFraudApiService, FraudApiService>((sp, http) =>
{
    var cfg = sp.GetRequiredService<IConfiguration>();
    var baseUrl = cfg["FraudApi:BaseUrl"] ?? throw new InvalidOperationException("FraudApi:BaseUrl missing");
    var timeoutSeconds = int.Parse(cfg["FraudApi:TimeoutSeconds"] ?? "10");

    http.BaseAddress = new Uri(baseUrl);
    http.Timeout = TimeSpan.FromSeconds(timeoutSeconds);
});

builder.Services.AddMassTransit(x =>
{
    x.UsingInMemory((_, __) => { });

    x.AddRider(rider =>
    {
        // ✅ Retry and circuit breaker must be configured on the rider consumer,
        //    because the Kafka rider is what actually executes Consume().
        rider.AddConsumer<TransactionConsumer>(cfg =>
        {
            cfg.UseMessageRetry(r =>
            {
                r.Exponential(
                    retryLimit: 5,
                    minInterval: TimeSpan.FromSeconds(1),
                    maxInterval: TimeSpan.FromSeconds(30),
                    intervalDelta: TimeSpan.FromSeconds(2));
                r.Handle<HttpRequestException>();
                r.Handle<TaskCanceledException>();
                r.Handle<FraudApiService.TransientFraudApiException>();
            });

            cfg.UseCircuitBreaker(cb =>
            {
                cb.TrackingPeriod = TimeSpan.FromMinutes(1);
                cb.TripThreshold = 15;
                cb.ActiveThreshold = 10;
                cb.ResetInterval = TimeSpan.FromMinutes(2);
            });
        });

        var outputTopic = builder.Configuration["Kafka:OutputTopic"]!;

        rider.AddProducer<string, KafkaFraudValidationService.Contracts.TransactionOutput>(outputTopic);

        rider.UsingKafka((context, k) =>
        {
            var config = context.GetRequiredService<IConfiguration>();
            var bootstrap = config["Kafka:BootstrapServers"]!;
            var inputTopic = config["Kafka:InputTopic"]!;
            var group = config["Kafka:ConsumerGroup"]!;
            var concurrentLimit = int.Parse(config["Processing:ConcurrentMessageLimit"] ?? "20");

            k.Host(bootstrap);

            k.TopicEndpoint<KafkaFraudValidationService.Contracts.TransactionInput>(inputTopic, group, e =>
            {
                e.ConfigureConsumer<TransactionConsumer>(context);
                e.ConcurrentMessageLimit = concurrentLimit;
            });
        });
    });
});

builder.Services.AddHostedService<Worker>();

var host = builder.Build();
await host.RunAsync();
