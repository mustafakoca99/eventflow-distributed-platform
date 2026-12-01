using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Text;
using EventFlow.Application.Services;
using EventFlow.Contracts.Requests;
using EventFlow.Contracts.Responses;
using EventFlow.Domain.Enums;
using Microsoft.AspNetCore.Mvc;
using Microsoft.IdentityModel.Tokens;

namespace EventFlow.Api.Controllers;

[ApiController]
[Route("api/dead-letters")]
public sealed class DeadLettersController : ControllerBase
{
    private readonly DeadLetterService _deadLetterService;

    public DeadLettersController(DeadLetterService deadLetterService)
    {
        _deadLetterService = deadLetterService;
    }

    [HttpGet]
    public async Task<ActionResult<IReadOnlyList<DeadLetterDto>>> List(
        [FromQuery] DeadLetterStatus? status = null,
        [FromQuery] int take = 50,
        CancellationToken cancellationToken = default)
    {
        var items = await _deadLetterService.ListAsync(status, take, cancellationToken);
        return Ok(items);
    }

    [HttpPost("{id:guid}/replay")]
    public async Task<ActionResult<DeadLetterDto>> Replay(
        Guid id,
        [FromBody] ReplayDeadLetterRequest? request,
        CancellationToken cancellationToken)
    {
        var result = await _deadLetterService.ReplayAsync(id, request ?? new ReplayDeadLetterRequest(), cancellationToken);
        return Ok(result);
    }

    [HttpPost("{id:guid}/discard")]
    public async Task<ActionResult<DeadLetterDto>> Discard(
        Guid id,
        [FromQuery] string? actor = "operator",
        [FromQuery] string? reason = null,
        CancellationToken cancellationToken = default)
    {
        var result = await _deadLetterService.DiscardAsync(id, actor ?? "operator", reason, cancellationToken);
        return Ok(result);
    }
}

[ApiController]
[Route("api/routing-rules")]
public sealed class RoutingRulesController : ControllerBase
{
    private readonly EventRoutingService _routingService;

    public RoutingRulesController(EventRoutingService routingService)
    {
        _routingService = routingService;
    }

    [HttpGet]
    public async Task<ActionResult<IReadOnlyList<RoutingRuleDto>>> List(CancellationToken cancellationToken)
        => Ok(await _routingService.ListRulesAsync(cancellationToken));

    [HttpPost]
    public async Task<ActionResult<RoutingRuleDto>> Create(
        [FromBody] CreateRoutingRuleRequest request,
        CancellationToken cancellationToken)
    {
        var created = await _routingService.CreateRuleAsync(request, cancellationToken);
        return Created($"/api/routing-rules/{created.Id}", created);
    }
}

[ApiController]
[Route("api")]
public sealed class PlatformOperationsController : ControllerBase
{
    private readonly EventQueryService _queryService;
    private readonly IConfiguration _configuration;

    public PlatformOperationsController(EventQueryService queryService, IConfiguration configuration)
    {
        _queryService = queryService;
        _configuration = configuration;
    }

    [HttpGet("metrics/dashboard")]
    public async Task<ActionResult<DashboardMetricsDto>> GetDashboardMetrics(CancellationToken cancellationToken)
        => Ok(await _queryService.GetDashboardMetricsAsync(cancellationToken));

    [HttpGet("audit-logs")]
    public async Task<ActionResult<IReadOnlyList<AuditLogDto>>> ListAuditLogs(
        [FromQuery] string? correlationId = null,
        [FromQuery] int take = 100,
        CancellationToken cancellationToken = default)
        => Ok(await _queryService.ListAuditLogsAsync(correlationId, take, cancellationToken));

    [HttpPost("auth/token")]
    public ActionResult<object> IssueDemoToken([FromBody] TokenRequest? request)
    {
        var username = string.IsNullOrWhiteSpace(request?.Username) ? "eventflow-admin" : request.Username.Trim();
        var role = string.IsNullOrWhiteSpace(request?.Role) ? "PlatformAdmin" : request.Role.Trim();

        var secret = _configuration["Auth:JwtSecret"] ?? "EventFlowSuperSecretSigningKey_ChangeInProduction_2026!";
        var issuer = _configuration["Auth:Issuer"] ?? "eventflow-platform";
        var audience = _configuration["Auth:Audience"] ?? "eventflow-clients";

        var key = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(secret));
        var credentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256);

        var claims = new[]
        {
            new Claim(JwtRegisteredClaimNames.Sub, username),
            new Claim(ClaimTypes.Name, username),
            new Claim(ClaimTypes.Role, role),
            new Claim(JwtRegisteredClaimNames.Jti, Guid.NewGuid().ToString())
        };

        var expires = DateTime.UtcNow.AddHours(8);
        var token = new JwtSecurityToken(issuer, audience, claims, expires: expires, signingCredentials: credentials);
        var jwt = new JwtSecurityTokenHandler().WriteToken(token);

        return Ok(new { accessToken = jwt, tokenType = "Bearer", expiresAtUtc = expires });
    }

    public sealed record TokenRequest(string? Username, string? Role);
}
