using EventFlow.Application.Abstractions;
using EventFlow.Domain.Entities;
using Microsoft.EntityFrameworkCore;

namespace EventFlow.Infrastructure.Persistence;

public sealed class EventFlowDbContext : DbContext, IUnitOfWork
{
    public EventFlowDbContext(DbContextOptions<EventFlowDbContext> options) : base(options) { }

    public DbSet<EventMessage> Events => Set<EventMessage>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<DeadLetterMessage> DeadLetterMessages => Set<DeadLetterMessage>();
    public DbSet<IdempotencyRecord> IdempotencyRecords => Set<IdempotencyRecord>();
    public DbSet<RoutingRule> RoutingRules => Set<RoutingRule>();
    public DbSet<AuditLog> AuditLogs => Set<AuditLog>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<EventMessage>(e =>
        {
            e.ToTable("events");
            e.HasKey(x => x.Id);
            e.Property(x => x.EventType).HasMaxLength(120).IsRequired();
            e.Property(x => x.Source).HasMaxLength(120).IsRequired();
            e.Property(x => x.CorrelationId).HasMaxLength(128).IsRequired();
            e.Property(x => x.CausationId).HasMaxLength(128);
            e.Property(x => x.IdempotencyKey).HasMaxLength(256).IsRequired();
            e.Property(x => x.RoutingKey).HasMaxLength(120).IsRequired();
            e.Property(x => x.SchemaVersion).HasMaxLength(24).IsRequired();
            e.Property(x => x.PayloadJson).IsRequired();
            e.Property(x => x.HeadersJson).IsRequired();
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(32).IsRequired();
            e.HasIndex(x => x.IdempotencyKey).IsUnique();
            e.HasIndex(x => x.CorrelationId);
            e.HasIndex(x => new { x.Status, x.OccurredAtUtc });
        });

        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox_messages");
            e.HasKey(x => x.Id);
            e.Property(x => x.EventType).HasMaxLength(120).IsRequired();
            e.Property(x => x.Exchange).HasMaxLength(120).IsRequired();
            e.Property(x => x.RoutingKey).HasMaxLength(120).IsRequired();
            e.Property(x => x.PayloadJson).IsRequired();
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(32).IsRequired();
            e.HasIndex(x => new { x.Status, x.NextAttemptAtUtc, x.CreatedAtUtc });
            e.HasIndex(x => x.EventId);
        });

        modelBuilder.Entity<DeadLetterMessage>(e =>
        {
            e.ToTable("dead_letter_messages");
            e.HasKey(x => x.Id);
            e.Property(x => x.EventType).HasMaxLength(120).IsRequired();
            e.Property(x => x.Source).HasMaxLength(120).IsRequired();
            e.Property(x => x.RoutingKey).HasMaxLength(120).IsRequired();
            e.Property(x => x.ConsumerName).HasMaxLength(120).IsRequired();
            e.Property(x => x.PayloadJson).IsRequired();
            e.Property(x => x.ErrorMessage).IsRequired();
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(32).IsRequired();
            e.Property(x => x.ReplayedBy).HasMaxLength(120);
            e.HasIndex(x => new { x.Status, x.FailedAtUtc });
            e.HasIndex(x => x.OriginalEventId);
        });

        modelBuilder.Entity<IdempotencyRecord>(e =>
        {
            e.ToTable("idempotency_records");
            e.HasKey(x => x.Id);
            e.Property(x => x.Key).HasMaxLength(256).IsRequired();
            e.Property(x => x.ConsumerName).HasMaxLength(120).IsRequired();
            e.HasIndex(x => new { x.Key, x.ConsumerName }).IsUnique();
            e.HasIndex(x => x.ExpiresAtUtc);
        });

        modelBuilder.Entity<RoutingRule>(e =>
        {
            e.ToTable("routing_rules");
            e.HasKey(x => x.Id);
            e.Property(x => x.Name).HasMaxLength(120).IsRequired();
            e.Property(x => x.EventTypePattern).HasMaxLength(120).IsRequired();
            e.Property(x => x.TargetExchange).HasMaxLength(120).IsRequired();
            e.Property(x => x.TargetRoutingKey).HasMaxLength(120).IsRequired();
            e.Property(x => x.TargetConsumer).HasMaxLength(120).IsRequired();
            e.HasIndex(x => new { x.IsEnabled, x.Priority });
        });

        modelBuilder.Entity<AuditLog>(e =>
        {
            e.ToTable("audit_logs");
            e.HasKey(x => x.Id);
            e.Property(x => x.CorrelationId).HasMaxLength(128).IsRequired();
            e.Property(x => x.Action).HasMaxLength(80).IsRequired();
            e.Property(x => x.Actor).HasMaxLength(120).IsRequired();
            e.Property(x => x.Details).IsRequired();
            e.Property(x => x.Severity).HasConversion<string>().HasMaxLength(24).IsRequired();
            e.HasIndex(x => x.EventId);
            e.HasIndex(x => x.CorrelationId);
            e.HasIndex(x => x.CreatedAtUtc);
        });
    }
}
