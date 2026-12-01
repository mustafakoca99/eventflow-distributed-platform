using EventFlow.Application.Abstractions;
using EventFlow.Contracts.Events;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Entities;
using FluentValidation;

namespace EventFlow.Application.Services;

public sealed record ResolvedRoute(string Exchange, string RoutingKey, string Consumer);

public sealed class EventRoutingService
{
    private readonly IRoutingRuleRepository _ruleRepository;
    private readonly IUnitOfWork _unitOfWork;
    private readonly IValidator<CreateRoutingRuleRequest> _validator;

    public EventRoutingService(
        IRoutingRuleRepository ruleRepository,
        IUnitOfWork unitOfWork,
        IValidator<CreateRoutingRuleRequest> validator)
    {
        _ruleRepository = ruleRepository;
        _unitOfWork = unitOfWork;
        _validator = validator;
    }

    public async Task<ResolvedRoute> ResolveAsync(
        string eventType,
        string? explicitRoutingKey,
        CancellationToken cancellationToken = default)
    {
        var rules = await _ruleRepository.GetActiveRulesOrderedAsync(cancellationToken);
        var matched = rules.FirstOrDefault(r => r.Matches(eventType));

        if (matched is not null)
        {
            return new ResolvedRoute(
                matched.TargetExchange,
                string.IsNullOrWhiteSpace(explicitRoutingKey) ? matched.TargetRoutingKey : explicitRoutingKey.Trim(),
                matched.TargetConsumer);
        }

        var normalizedKey = !string.IsNullOrWhiteSpace(explicitRoutingKey)
            ? explicitRoutingKey.Trim()
            : eventType.Trim().ToLowerInvariant();

        var consumer = normalizedKey switch
        {
            var k when k.StartsWith("order.", StringComparison.OrdinalIgnoreCase) => "OrderWorker",
            var k when k.StartsWith("inventory.", StringComparison.OrdinalIgnoreCase) => "OrderWorker",
            var k when k.StartsWith("payment.", StringComparison.OrdinalIgnoreCase) => "PaymentWorker",
            var k when k.StartsWith("notification.", StringComparison.OrdinalIgnoreCase) => "NotificationWorker",
            _ => "OrderWorker"
        };

        return new ResolvedRoute(EventRouting.ExchangeName, normalizedKey, consumer);
    }

    public async Task<RoutingRuleDto> CreateRuleAsync(
        CreateRoutingRuleRequest request,
        CancellationToken cancellationToken = default)
    {
        await _validator.ValidateAndThrowAsync(request, cancellationToken);

        var rule = RoutingRule.Create(
            request.Name,
            request.EventTypePattern,
            request.TargetExchange,
            request.TargetRoutingKey,
            request.TargetConsumer,
            request.Priority,
            request.IsEnabled);

        await _ruleRepository.AddAsync(rule, cancellationToken);
        await _unitOfWork.SaveChangesAsync(cancellationToken);

        return Map(rule);
    }

    public async Task<IReadOnlyList<RoutingRuleDto>> ListRulesAsync(CancellationToken cancellationToken = default)
    {
        var rules = await _ruleRepository.ListAllAsync(cancellationToken);
        return rules.Select(Map).ToList();
    }

    private static RoutingRuleDto Map(RoutingRule r) => new(
        r.Id,
        r.Name,
        r.EventTypePattern,
        r.TargetExchange,
        r.TargetRoutingKey,
        r.TargetConsumer,
        r.Priority,
        r.IsEnabled,
        r.CreatedAtUtc);
}
