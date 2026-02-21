using KafkaFraudValidationService.Contracts;
using KafkaFraudValidationService.Services;
using MassTransit;
using Microsoft.Extensions.Logging;

namespace KafkaFraudValidationService.Consumers;

public sealed class TransactionConsumer : IConsumer<TransactionInput>
{
    // Must match retryLimit in Program.cs UseMessageRetry configuration.
    private const int RetryLimit = 5;

    private readonly IFraudApiService _fraudApi;
    private readonly ITopicProducer<string, TransactionOutput> _outputProducer;
    private readonly ILogger<TransactionConsumer> _logger;

    public TransactionConsumer(
        IFraudApiService fraudApi,
        ITopicProducer<string, TransactionOutput> outputProducer,
        ILogger<TransactionConsumer> logger)
    {
        _fraudApi = fraudApi;
        _outputProducer = outputProducer;
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<TransactionInput> context)
    {
        var msg = context.Message;
        var processedAt = DateTime.UtcNow;

        _logger.LogInformation("Processing {TransactionId}", msg.TransactionId);

        try
        {
            var req = new FraudValidationRequest(msg.TransactionId, msg.Amount, msg.CustomerId);
            var (isValid, recommendation) = await _fraudApi.ValidateAsync(req, context.CancellationToken);

            var output = new TransactionOutput(
                msg.TransactionId, "Success",
                isValid, recommendation,
                null, null,
                processedAt);

            await _outputProducer.Produce(
                msg.TransactionId,   // Kafka Key
                output,
                context.CancellationToken);
        }
        catch (FraudApiService.PermanentFraudApiException ex)
        {
            _logger.LogWarning("Permanent failure for {TransactionId}", msg.TransactionId);

            var output = new TransactionOutput(
                msg.TransactionId, "Failed",
                null, null,
                $"Permanent failure {(int)ex.StatusCode}",
                ex.ResponseBody,
                processedAt);

            await _outputProducer.Produce(
                msg.TransactionId,   // Kafka Key
                output,
                context.CancellationToken);
        }
        catch (FraudApiService.TransientFraudApiException ex)
        {
            var attempt = context.GetRetryAttempt(); // 0 = initial, 1‥5 = retries

            if (attempt >= RetryLimit)
            {
                // All retries exhausted — publish a Failed record instead of faulting.
                _logger.LogError(ex,
                    "Transient failure for {TransactionId} after {RetryLimit} retry attempts, giving up",
                    msg.TransactionId, RetryLimit);

                var output = new TransactionOutput(
                    msg.TransactionId, "Failed",
                    null, null,
                    $"External API timeout after {RetryLimit} retry attempts",
                    ex.Message,
                    processedAt);

                await _outputProducer.Produce(
                    msg.TransactionId,
                    output,
                    context.CancellationToken);

                return; // do NOT rethrow — message is handled
            }

            _logger.LogWarning(ex,
                "Transient failure for {TransactionId}, will retry (attempt {Attempt}/{RetryLimit})",
                msg.TransactionId, attempt, RetryLimit);
            throw;
        }
        //catch (Exception ex)
        //{
        //    _logger.LogWarning("Processing failure for {TransactionId}", msg.TransactionId);

        //    var output = new TransactionOutput(
        //        msg.TransactionId, "Failed",
        //        null, null,
        //        "Processing failed after retries",
        //        ex.ToString(),
        //        processedAt);

        //    await _outputProducer.Produce(
        //        msg.TransactionId,   // Kafka Key
        //        output,
        //        context.CancellationToken);
        //}
    }
}
