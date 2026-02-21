using Microsoft.AspNetCore.Mvc;

namespace FraudApiMock.Controllers;

[ApiController]
[Route("v1/validate")]
public class FraudController : ControllerBase
{
    public record ValidateReq(string TransactionId, decimal Amount, string CustomerId);

    [HttpPost]
    public async Task<IActionResult> ValidateAsync([FromBody] ValidateReq req)
    {

        await Task.Delay(2000); // use for testing Concurrent Message Processing

        // Pamernent failure (should not retry)
        if (req.CustomerId == "CUST-BLACKLIST")
        {
            return UnprocessableEntity(new
            {
                isValid = false,
                recommendation = "Reject",
                reason = "Customer blacklisted"
            });
        }

        if (req.TransactionId.StartsWith("FORCE-503"))
        {
            return StatusCode(503);
        }

        // ）Error code 500 (Internal Server Error retryable)
        if (req.Amount >= 1000 && Random.Shared.NextDouble() < 0.4)
        {
            return StatusCode(503);
        }

        // Successful response
        return Ok(new
        {
            isValid = true,
            recommendation = "Approve"
        });
    }
}
