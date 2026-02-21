using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace KafkaFraudValidationService.Contracts
{
    public sealed record FraudValidationRequest(
        string TransactionId,
        decimal Amount,
        string CustomerId
    );
}