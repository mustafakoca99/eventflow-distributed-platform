using EventFlow.Contracts.Requests;
using FluentValidation;

namespace EventFlow.Application.Validators;

public sealed class PublishEventRequestValidator : AbstractValidator<PublishEventRequest>
{
    public PublishEventRequestValidator()
    {
        RuleFor(x => x.EventType)
            .NotEmpty().WithMessage("EventType is required.")
            .MaximumLength(120)
            .Matches("^[a-zA-Z0-9._-]+$").WithMessage("EventType may only contain letters, digits, dots, underscores, and hyphens.");

        RuleFor(x => x.Source)
            .NotEmpty().WithMessage("Source service identifier is required.")
            .MaximumLength(120);

        RuleFor(x => x.Payload)
            .NotNull().WithMessage("Payload is required.");

        RuleFor(x => x.MaxRetries)
            .InclusiveBetween(0, 10).WithMessage("MaxRetries must be between 0 and 10.");

        RuleFor(x => x.SchemaVersion)
            .NotEmpty()
            .MaximumLength(20);
    }
}

public sealed class CreateRoutingRuleRequestValidator : AbstractValidator<CreateRoutingRuleRequest>
{
    public CreateRoutingRuleRequestValidator()
    {
        RuleFor(x => x.Name).NotEmpty().MaximumLength(120);
        RuleFor(x => x.EventTypePattern).NotEmpty().MaximumLength(120);
        RuleFor(x => x.TargetExchange).NotEmpty().MaximumLength(120);
        RuleFor(x => x.TargetRoutingKey).NotEmpty().MaximumLength(120);
        RuleFor(x => x.TargetConsumer).NotEmpty().MaximumLength(120);
        RuleFor(x => x.Priority).InclusiveBetween(1, 10000);
    }
}
