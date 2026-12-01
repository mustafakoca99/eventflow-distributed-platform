namespace EventFlow.Domain.Exceptions;

public class DomainException : Exception
{
    public string Code { get; }

    public DomainException(string code, string message) : base(message)
    {
        Code = code;
    }
}

public sealed class DuplicateEventException : DomainException
{
    public string IdempotencyKey { get; }

    public DuplicateEventException(string idempotencyKey)
        : base("DUPLICATE_EVENT", $"An event with idempotency key '{idempotencyKey}' has already been accepted.")
    {
        IdempotencyKey = idempotencyKey;
    }
}

public sealed class EntityNotFoundException : DomainException
{
    public EntityNotFoundException(string entityName, object id)
        : base("NOT_FOUND", $"{entityName} with id '{id}' was not found.")
    {
    }
}

public sealed class InvalidStateTransitionException : DomainException
{
    public InvalidStateTransitionException(string entityName, string fromState, string toState)
        : base("INVALID_TRANSITION", $"Cannot transition {entityName} from '{fromState}' to '{toState}'.")
    {
    }
}
