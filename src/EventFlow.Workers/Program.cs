using EventFlow.Application;
using EventFlow.Application.Abstractions;
using EventFlow.Infrastructure;
using EventFlow.Infrastructure.Persistence;
using EventFlow.Workers.Consumers;
using EventFlow.Workers.Handlers;
using EventFlow.Workers.Processing;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddEventFlowApplication();

var apiBaseUrl = builder.Configuration["ApiCallback:BaseUrl"] ?? "http://eventflow-api:8080";
builder.Services.AddHttpClient<IRealtimeNotifier, HttpRealtimeNotifier>(client =>
{
    client.BaseAddress = new Uri(apiBaseUrl);
    client.Timeout = TimeSpan.FromSeconds(5);
});

builder.Services.AddEventFlowInfrastructure(builder.Configuration, serviceName: "EventFlow.Workers");

builder.Services.AddScoped<EventProcessingPipeline>();
builder.Services.AddScoped<OrderWorkerHandler>();
builder.Services.AddScoped<PaymentWorkerHandler>();
builder.Services.AddScoped<NotificationWorkerHandler>();

if (builder.Configuration.GetValue<bool>("RabbitMq:Enabled"))
{
    builder.Services.AddHostedService<RabbitMqWorkerHostedService<OrderWorkerHandler>>();
    builder.Services.AddHostedService<RabbitMqWorkerHostedService<PaymentWorkerHandler>>();
    builder.Services.AddHostedService<RabbitMqWorkerHostedService<NotificationWorkerHandler>>();
}

var host = builder.Build();

using (var scope = host.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<EventFlowDbContext>();
    await DatabaseSeeder.EnsureSeededAsync(db);
}

await host.RunAsync();
