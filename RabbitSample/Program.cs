using MassTransit;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using RabbitSample.Messages;
using Serilog;
using Serilog.Sinks.Elasticsearch;
using System.Diagnostics;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using System.Diagnostics.Metrics;

const string messageText = "Test message";
const string serviceName = "RabbitSample";

var activitySource = new ActivitySource(serviceName);
var meter = new Meter(serviceName);
var publishedCounter = meter.CreateCounter<long>("rabbit.messages.published");
var consumedCounter = meter.CreateCounter<long>("rabbit.messages.consumed");

var resourceBuilder = ResourceBuilder.CreateDefault().AddService(serviceName);
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .SetResourceBuilder(resourceBuilder)
    .AddSource(serviceName)
    .AddConsoleExporter()
    .Build();

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://localhost:9464");
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics
            .SetResourceBuilder(resourceBuilder)
            .AddMeter(serviceName)
            .AddPrometheusExporter();
    });

var metricsApp = builder.Build();
metricsApp.MapPrometheusScrapingEndpoint();
var metricsTask = metricsApp.RunAsync();

Log.Logger = new LoggerConfiguration()
    .Enrich.FromLogContext()
    .WriteTo.Console()
    .WriteTo.Elasticsearch(new ElasticsearchSinkOptions(new Uri("http://localhost:9200"))
    {
        AutoRegisterTemplate = true,
        IndexFormat = "rabbitsample-logs-{0:yyyy.MM.dd}"
    })
    .CreateLogger();

var busControl = Bus.Factory.CreateUsingRabbitMq(cfg =>
{
    cfg.Host("localhost", "/", h =>
    {
        h.Username("guest");
        h.Password("guest");
    });

    cfg.ReceiveEndpoint("test-messages", e =>
    {
        e.Handler<TestMessage>(context =>
        {
            using var activity = activitySource.StartActivity("consume message", ActivityKind.Cons  umer);
            activity?.SetTag("message.text", context.Message.Text);
            activity?.SetTag("message.timestamp", context.Message.Timestamp);

            consumedCounter.Add(1);
            Log.Information("Received: {Text} - {Timestamp:O}", context.Message.Text, context.Message.Timestamp);
            return Task.CompletedTask;
        });
    });
});

await busControl.StartAsync();
try
{
    CancellationTokenSource cts = new(TimeSpan.FromMinutes(5));
    while(!cts.IsCancellationRequested)
    {
        using var activity = activitySource.StartActivity("publish message", ActivityKind.Producer);
        var timestamp = DateTime.UtcNow;
        activity?.SetTag("message.text", messageText);
        activity?.SetTag("message.timestamp", timestamp);

        await busControl.Publish(new TestMessage(messageText, timestamp));
        publishedCounter.Add(1);
        Log.Information("Message published.");
        await Task.Delay(1000);
    }
}
finally
{
    await busControl.StopAsync();
    await metricsApp.StopAsync();
    Log.CloseAndFlush();
}
namespace RabbitSample.Messages
{
    public record TestMessage(string Text, DateTime Timestamp);
}

