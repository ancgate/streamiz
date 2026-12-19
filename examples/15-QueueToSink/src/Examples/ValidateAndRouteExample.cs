using System.Text.Json;
using Streamiz.Examples.Common;
using Streamiz.Kafka.Net;

namespace Streamiz.Examples.QueueToSink.Examples;

/// <summary>
/// Reads raw orders from a topic, parses each message with ChoETL, validates it, and routes it:
/// valid orders go to the sink topic as JSON, invalid ones go to the error topic with the reason
/// and the original message. Nothing is dropped and the application never stops on a bad message.
/// </summary>
public class ValidateAndRouteExample : IExample
{
    public const string SourceTopic = "orders-raw";
    public const string SinkTopic = "orders-valid";
    public const string ErrorTopic = "orders-errors";

    private static readonly JsonSerializerOptions Json = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    public string Name => "validate-and-route";
    public string Description => "Parses raw CSV orders with ChoETL, sends valid ones to a sink topic as JSON and invalid ones to an error topic with the reason.";
    public IEnumerable<string> InputTopics => new[] { SourceTopic };

    public void BuildTopology(StreamBuilder builder)
    {
        var branches = builder
            .Stream<string, string>(SourceTopic)
            .MapValues((_, raw, _) => OrderParser.Check(raw), "parse-and-validate")
            .Branch("route",
                (_, order, _) => order.IsValid,
                (_, _, _) => true);

        branches[0]
            .MapValues((_, order, _) => JsonSerializer.Serialize(order.Order, Json), "to-json")
            .To(SinkTopic);

        branches[1]
            .MapValues((_, order, _) => JsonSerializer.Serialize(new RejectedOrder(order.Error, order.Raw), Json), "to-error")
            .To(ErrorTopic);
    }

    public void Configure(StreamConfig config)
    {
        // nothing special: parsing errors are values, not exceptions, so no handler is needed
    }
}
