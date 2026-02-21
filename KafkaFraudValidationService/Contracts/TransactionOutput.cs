using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace KafkaFraudValidationService.Contracts
{
    public sealed record TransactionOutput(
        string TransactionId,
        string Status,                 // "Success" | "Failed"
        bool? IsValid,                 // success: true/false; failed: null
        string? Recommendation,        // success: "Approve"/...
        string? ErrorReason,           // failed
        string? ErrorDetails,          // failed
        DateTime ProcessedAt
    );
}
