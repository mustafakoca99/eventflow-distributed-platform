using EventFlow.Application.Abstractions;
using EventFlow.Application.Services;
using EventFlow.Application.Validators;
using FluentValidation;
using Microsoft.Extensions.DependencyInjection;

namespace EventFlow.Application;

public static class DependencyInjection
{
    public static IServiceCollection AddEventFlowApplication(this IServiceCollection services)
    {
        services.AddSingleton<IClock, SystemClock>();
        services.AddSingleton<IRetryPolicy>(_ => new ExponentialBackoffRetryPolicy());

        services.AddValidatorsFromAssemblyContaining<PublishEventRequestValidator>();

        services.AddScoped<EventRoutingService>();
        services.AddScoped<EventIngestionService>();
        services.AddScoped<EventQueryService>();
        services.AddScoped<DeadLetterService>();
        services.AddScoped<OutboxDispatcherService>();

        return services;
    }
}
