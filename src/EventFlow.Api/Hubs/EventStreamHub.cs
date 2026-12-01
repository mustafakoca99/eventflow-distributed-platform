using Microsoft.AspNetCore.SignalR;

namespace EventFlow.Api.Hubs;

public sealed class EventStreamHub : Hub
{
    public async Task JoinCorrelationGroup(string correlationId)
    {
        if (!string.IsNullOrWhiteSpace(correlationId))
        {
            await Groups.AddToGroupAsync(Context.ConnectionId, $"corr:{correlationId.Trim()}");
        }
    }

    public async Task LeaveCorrelationGroup(string correlationId)
    {
        if (!string.IsNullOrWhiteSpace(correlationId))
        {
            await Groups.RemoveFromGroupAsync(Context.ConnectionId, $"corr:{correlationId.Trim()}");
        }
    }
}
