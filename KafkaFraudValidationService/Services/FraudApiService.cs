using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Net;
using System.Net.Http.Json;
using KafkaFraudValidationService.Contracts;

namespace KafkaFraudValidationService.Services
{
    public interface IFraudApiService
    {
        Task<(bool IsValid, string? Recommendation)> ValidateAsync(FraudValidationRequest request, CancellationToken ct);
    }

    public sealed class FraudApiService : IFraudApiService
    {
        private readonly HttpClient _http;

        public FraudApiService(HttpClient http) => _http = http;

        public async Task<(bool IsValid, string? Recommendation)> ValidateAsync(FraudValidationRequest request, CancellationToken ct)
        {
            HttpResponseMessage resp;

            try
            {
                resp = await _http.PostAsJsonAsync("/v1/validate", request, ct);
            }
            catch (TaskCanceledException ex)
            {
                // HttpClient timeout or network hang
                throw new TransientFraudApiException(HttpStatusCode.RequestTimeout, $"Timeout: {ex.Message}");
            }
            catch (HttpRequestException ex)
            {
                // DNS/connection failure/connection reset, etc.
                throw new TransientFraudApiException(0, $"Network error: {ex.Message}");
                // If you don't like 0, you could change StatusCode to HttpStatusCode? (nullable)
            }

            using (resp)
            {
                // 4xx Permanent failure
                if ((int)resp.StatusCode is >= 400 and < 500)
                {
                    var body = await resp.Content.ReadAsStringAsync(ct);
                    throw new PermanentFraudApiException(resp.StatusCode, body);
                }

                // 5xx/408 Transient failure
                if (resp.StatusCode == HttpStatusCode.RequestTimeout || (int)resp.StatusCode >= 500)
                {
                    var body = await resp.Content.ReadAsStringAsync(ct);
                    throw new TransientFraudApiException(resp.StatusCode, body);
                }

                resp.EnsureSuccessStatusCode();

                var json = await resp.Content.ReadFromJsonAsync<FraudApiResponse>(cancellationToken: ct)
                           ?? throw new InvalidOperationException("Fraud API response body is empty.");

                return (json.IsValid, json.Recommendation);
            }
        }

        private sealed record FraudApiResponse(bool IsValid, string? Recommendation);

        public sealed class PermanentFraudApiException : Exception
        {
            public HttpStatusCode? StatusCode { get; }
            public string ResponseBody { get; }

            public PermanentFraudApiException(HttpStatusCode statusCode, string responseBody)
                : base($"Permanent fraud API failure ({(int)statusCode}).")
            {
                StatusCode = statusCode;
                ResponseBody = responseBody;
            }
        }

        public sealed class TransientFraudApiException : Exception
        {
            public HttpStatusCode StatusCode { get; }
            public string ResponseBody { get; }

            public TransientFraudApiException(HttpStatusCode statusCode, string responseBody)
                : base($"Transient fraud API failure ({(int)statusCode}).")
            {
                StatusCode = statusCode;
                ResponseBody = responseBody;
            }
        }
    }
}