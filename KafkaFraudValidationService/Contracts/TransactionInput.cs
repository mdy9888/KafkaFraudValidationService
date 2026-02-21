using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace KafkaFraudValidationService.Contracts
{
    public sealed record TransactionInput(
        string TransactionId,
        string CustomerId,
        decimal Amount,
        string Currency,
        string MerchantId,
        DateTime Timestamp
    );
}
