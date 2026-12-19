using ChoETL;

namespace Streamiz.Examples.QueueToSink.Examples;

/// <summary>
/// An order as it arrives on the queue: one CSV line, no header,
/// <c>orderId,customerId,product,quantity,unitPrice</c>. ChoETL maps the columns by position.
/// </summary>
public class Order
{
    [ChoCSVRecordField(1)] public string OrderId { get; set; }
    [ChoCSVRecordField(2)] public string CustomerId { get; set; }
    [ChoCSVRecordField(3)] public string Product { get; set; }
    [ChoCSVRecordField(4)] public int Quantity { get; set; }
    [ChoCSVRecordField(5)] public decimal UnitPrice { get; set; }
}

/// <summary>What the error topic receives: the reason, and the raw message so it can be fixed and replayed.</summary>
public record RejectedOrder(string Reason, string Raw);

/// <summary>The result of parsing and validating one message: either an order or a reason to reject it.</summary>
public record CheckedOrder(Order Order, string Raw, string Error)
{
    public bool IsValid => Error == null;
}
