using System.Text.Json;
using NUnit.Framework;
using Streamiz.Examples.Common;
using Streamiz.Examples.QueueToSink.Examples;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.Mock;

namespace Streamiz.Examples.QueueToSink.Tests;

public class ValidateAndRouteTests
{
    private static TopologyTestDriver Driver(IExample example)
    {
        var builder = new StreamBuilder();
        example.BuildTopology(builder);
        return new TopologyTestDriver(builder.Build(), ExampleRunner.CreateConfig(example));
    }

    [Test]
    public void ValidOrdersReachTheSinkAndBadOnesTheErrorTopic()
    {
        using var driver = Driver(new ValidateAndRouteExample());
        var source = driver.CreateInputTopic<string, string>(ValidateAndRouteExample.SourceTopic);
        var sink = driver.CreateOutputTopic<string, string>(ValidateAndRouteExample.SinkTopic);
        var errors = driver.CreateOutputTopic<string, string>(ValidateAndRouteExample.ErrorTopic);

        source.PipeInput("o1", "o1,c1,keyboard,2,49.90");
        source.PipeInput("o2", "o2,,mouse,1,19.99");          // no customer
        source.PipeInput("o3", "o3,c3,screen,two,199.00");    // quantity isn't a number
        source.PipeInput("o4", "o4,c4,cable,-3,5.00");        // negative quantity
        source.PipeInput("o5", "o5,c5,headset,1,89.50");

        var valid = sink.ReadKeyValueList().ToList();
        CollectionAssert.AreEqual(new[] { "o1", "o5" }, valid.Select(r => r.Message.Key).ToList());

        using (var o1 = JsonDocument.Parse(valid[0].Message.Value))
        {
            Assert.AreEqual("o1", o1.RootElement.GetProperty("orderId").GetString());
            Assert.AreEqual("c1", o1.RootElement.GetProperty("customerId").GetString());
            Assert.AreEqual("keyboard", o1.RootElement.GetProperty("product").GetString());
            Assert.AreEqual(2, o1.RootElement.GetProperty("quantity").GetInt32());
            Assert.AreEqual(49.90m, o1.RootElement.GetProperty("unitPrice").GetDecimal());
        }

        var rejected = errors.ReadKeyValueList().ToList();
        CollectionAssert.AreEqual(new[] { "o2", "o3", "o4" }, rejected.Select(r => r.Message.Key).ToList());

        var reasons = rejected.Select(r => JsonDocument.Parse(r.Message.Value).RootElement).ToList();
        Assert.AreEqual("missing customer id", reasons[0].GetProperty("reason").GetString());
        StringAssert.StartsWith("unparseable", reasons[1].GetProperty("reason").GetString());
        Assert.AreEqual("quantity must be positive, was -3", reasons[2].GetProperty("reason").GetString());
        // the raw message travels with the reason so it can be fixed and replayed
        Assert.AreEqual("o3,c3,screen,two,199.00", reasons[1].GetProperty("raw").GetString());
    }

    [Test]
    public void AnEmptyMessageIsRejected()
    {
        using var driver = Driver(new ValidateAndRouteExample());
        var source = driver.CreateInputTopic<string, string>(ValidateAndRouteExample.SourceTopic);
        var errors = driver.CreateOutputTopic<string, string>(ValidateAndRouteExample.ErrorTopic);

        source.PipeInput("o6", "");

        var reason = JsonDocument.Parse(errors.ReadValue()).RootElement.GetProperty("reason").GetString();
        Assert.AreEqual("empty message", reason);
    }

    [TestCase("o1,c1,keyboard,2,49.90", null)]
    [TestCase("o1,c1,,2,49.90", "missing product")]
    [TestCase("o1,c1,keyboard,0,49.90", "quantity must be positive, was 0")]
    [TestCase("o1,c1,keyboard,1,0", "unit price must be positive, was 0")]
    [TestCase(",c1,keyboard,1,1", "missing order id")]
    public void ValidationRules(string raw, string expected)
    {
        Assert.AreEqual(expected, OrderParser.Check(raw).Error);
    }

    [TestCase("o1,c1,keyboard,2,49.90,unexpected")]
    [TestCase("o1,c1,keyboard,2")]
    [TestCase("o1,c1,keyboard,2,49.90\no2,c2,mouse,1,19.99")]
    public void MalformedMessagesAreRejected(string raw)
    {
        StringAssert.StartsWith("unparseable", OrderParser.Check(raw).Error);
    }
}
