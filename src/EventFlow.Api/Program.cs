using System.Text;
using System.Text.Json.Serialization;
using EventFlow.Api.Hubs;
using EventFlow.Api.Middleware;
using EventFlow.Api.Services;
using EventFlow.Application;
using EventFlow.Application.Abstractions;
using EventFlow.Infrastructure;
using EventFlow.Infrastructure.Persistence;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers()
    .AddJsonOptions(options =>
    {
        options.JsonSerializerOptions.Converters.Add(new JsonStringEnumConverter());
    });

builder.Services.AddOpenApi();
builder.Services.AddHealthChecks();
builder.Services.AddSignalR();

builder.Services.AddCors(options =>
{
    options.AddPolicy("DashboardPolicy", policy =>
    {
        var origins = builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>()
            ?? ["http://localhost:5173", "http://localhost:3000", "http://localhost:8080"];

        policy.WithOrigins(origins)
            .AllowAnyHeader()
            .AllowAnyMethod()
            .AllowCredentials();
    });
});

var jwtSecret = builder.Configuration["Auth:JwtSecret"] ?? "EventFlowSuperSecretSigningKey_ChangeInProduction_2026!";
var jwtIssuer = builder.Configuration["Auth:Issuer"] ?? "eventflow-platform";
var jwtAudience = builder.Configuration["Auth:Audience"] ?? "eventflow-clients";

builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
    .AddJwtBearer(options =>
    {
        options.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateIssuer = true,
            ValidateAudience = true,
            ValidateLifetime = true,
            ValidateIssuerSigningKey = true,
            ValidIssuer = jwtIssuer,
            ValidAudience = jwtAudience,
            IssuerSigningKey = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(jwtSecret))
        };
    });

builder.Services.AddAuthorization();

builder.Services.AddEventFlowApplication();
builder.Services.AddSingleton<IRealtimeNotifier, SignalRRealtimeNotifier>();
builder.Services.AddEventFlowInfrastructure(builder.Configuration, serviceName: "EventFlow.Api");

if (builder.Configuration.GetValue<bool>("Outbox:Enabled", true))
{
    builder.Services.AddHostedService<OutboxBackgroundProcessor>();
}

if (!builder.Configuration.GetValue<bool>("RabbitMq:Enabled") &&
    builder.Configuration.GetValue<bool>("InMemoryWorkers:Enabled", true))
{
    builder.Services.AddHostedService<InMemoryWorkerBackgroundService>();
}

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<EventFlowDbContext>();
    await DatabaseSeeder.EnsureSeededAsync(db);
}

app.UseMiddleware<GlobalExceptionMiddleware>();
app.UseCors("DashboardPolicy");
app.UseAuthentication();
app.UseAuthorization();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapHealthChecks("/health");
app.MapControllers();
app.MapHub<EventStreamHub>("/hubs/events");

app.Run();

public partial class Program;
