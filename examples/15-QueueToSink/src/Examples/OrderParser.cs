using System.Globalization;
using ChoETL;

namespace Streamiz.Examples.QueueToSink.Examples;

/// <summary>Parses a message with ChoETL, then checks the business rules.</summary>
public static class OrderParser
{
    public static CheckedOrder Check(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
            return new CheckedOrder(null, raw, "empty message");

        Order order;
        try
        {
            // the [ChoCSVRecordField] positions tell ChoETL the line has no header
            using var reader = ChoCSVReader<Order>.LoadText(raw)
                .ErrorMode(ChoErrorMode.ThrowAndStop);
            // invariant culture so "49.90" means the same on every machine
            reader.Configuration.Culture = CultureInfo.InvariantCulture;
            // exactly five columns: an extra or missing field is a malformed message, not one to trim
            reader.Configuration.ColumnCountStrict = true;
            // one order per message: a second line would otherwise be dropped silently
            order = reader.SingleOrDefault();
        }
        catch (Exception e)
        {
            return new CheckedOrder(null, raw, $"unparseable: {Innermost(e).Message}");
        }

        if (order == null)
            return new CheckedOrder(null, raw, "unparseable: no record");

        var error = Validate(order);
        return new CheckedOrder(error == null ? order : null, raw, error);
    }

    /// <summary>Returns why the order is invalid, or null when it's valid.</summary>
    public static string Validate(Order order)
    {
        if (string.IsNullOrWhiteSpace(order.OrderId)) return "missing order id";
        if (string.IsNullOrWhiteSpace(order.CustomerId)) return "missing customer id";
        if (string.IsNullOrWhiteSpace(order.Product)) return "missing product";
        if (order.Quantity <= 0) return $"quantity must be positive, was {order.Quantity}";
        if (order.UnitPrice <= 0) return $"unit price must be positive, was {order.UnitPrice.ToString(CultureInfo.InvariantCulture)}";
        return null;
    }

    private static Exception Innermost(Exception e)
    {
        while (e.InnerException != null) e = e.InnerException;
        return e;
    }
}
