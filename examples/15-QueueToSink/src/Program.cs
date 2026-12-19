using Streamiz.Examples.Common;
using Streamiz.Examples.QueueToSink.Examples;

return await ExampleRunner.RunAsync(new IExample[]
{
    new ValidateAndRouteExample()
}, args);
