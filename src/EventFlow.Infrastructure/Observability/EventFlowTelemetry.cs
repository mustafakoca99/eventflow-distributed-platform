using System.Diagnostics;
using System.Diagnostics.Metrics;
using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Responses;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace EventFlow.Infrastructure.Observability;

public static class EventFlowTelemetry
{
    public const string ServiceActivitySourceName = "EventFlow.Platform";
    public const string MeterName = "EventFlow.Metrics";

    public static readonly ActivitySource ActivitySource = new(ServiceActivitySourceName);
    public static readonly Meter Meter = new(MeterName, "1.0.0");

    public static readonly Counter<long> EventsIngested = Meter.CreateCounter<long>(
        "eventflow_events_ingested_total",
        description: "Total events accepted into EventFlow.");

    public static readonly Counter<long> EventsProcessed = Meter.CreateCounter<long>(
        "eventflow_events_processed_total",
        description: "Total events successfully processed by workers.");

    public static readonly Counter<long> EventsFailed = Meter.CreateCounter<long>(
        "eventflow_events_failed_total",
        description: "Total events moved to Dead Letter Queue.");

    public static readonly Counter<long> EventsRetried = Meter.CreateCounter<long>(
        "eventflow_events_retried_total",
        description: "Total worker retry attempts scheduled with exponential backoff.");

    public static readonly Histogram<double> ProcessingDurationMs = Meter.CreateHistogram<double>(
        "eventflow_event_processing_duration_ms",
        unit: "ms",
        description: "End-to-end event processing latency in milliseconds.");

    public static IServiceCollection AddEventFlowObservability(
        this IServiceCollection services,
        IConfiguration configuration,
        string serviceName)
    {
        var otlpEndpoint = configuration["OpenTelemetry:OtlpEndpoint"];

        services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(serviceName: serviceName, serviceVersion: "1.0.0"))
            .WithTracing(tracing =>
            {
                tracing
                    .AddSource(ServiceActivitySourceName)
                    .AddAspNetCoreInstrumentation()
                    .AddHttpClientInstrumentation();

                if (!string.IsNullOrWhiteSpace(otlpEndpoint))
                {
                    tracing.AddOtlpExporter(o => o.Endpoint = new Uri(otlpEndpoint));
                }
            })
            .WithMetrics(metrics =>
            {
                metrics
                    .AddMeter(MeterName)
                    .AddAspNetCoreInstrumentation()
                    .AddHttpClientInstrumentation();

                if (!string.IsNullOrWhiteSpace(otlpEndpoint))
                {
                    metrics.AddOtlpExporter(o => o.Endpoint = new Uri(otlpEndpoint));
                }
            });

        return services;
    }
}

public sealed class NullRealtimeNotifier : IRealtimeNotifier
{
    public Task NotifyEventUpdateAsync(RealtimeEventNotification notification, CancellationToken cancellationToken = default)
        => Task.CompletedTask;
}
