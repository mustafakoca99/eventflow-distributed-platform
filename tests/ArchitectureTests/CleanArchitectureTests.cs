using EventFlow.Api.Controllers;
using EventFlow.Application;
using EventFlow.Contracts.Events;
using EventFlow.Domain.Entities;
using EventFlow.Infrastructure.Persistence;
using NetArchTest.Rules;

namespace ArchitectureTests;

public sealed class CleanArchitectureTests
{
    private const string DomainNamespace = "EventFlow.Domain";
    private const string ApplicationNamespace = "EventFlow.Application";
    private const string InfrastructureNamespace = "EventFlow.Infrastructure";
    private const string ApiNamespace = "EventFlow.Api";
    private const string WorkersNamespace = "EventFlow.Workers";

    [Fact]
    public void Domain_Should_Not_Depend_On_Outer_Layers_Or_Infrastructure_Packages()
    {
        var result = Types.InAssembly(typeof(EventMessage).Assembly)
            .ShouldNot()
            .HaveDependencyOnAny(
                ApplicationNamespace,
                InfrastructureNamespace,
                ApiNamespace,
                WorkersNamespace,
                "Microsoft.EntityFrameworkCore",
                "RabbitMQ.Client",
                "StackExchange.Redis")
            .GetResult();

        Assert.True(result.IsSuccessful, $"Domain layer violated Clean Architecture: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }

    [Fact]
    public void Application_Should_Not_Depend_On_Infrastructure_Api_Or_Workers()
    {
        var result = Types.InAssembly(typeof(DependencyInjection).Assembly)
            .ShouldNot()
            .HaveDependencyOnAny(
                InfrastructureNamespace,
                ApiNamespace,
                WorkersNamespace,
                "Microsoft.EntityFrameworkCore",
                "RabbitMQ.Client",
                "StackExchange.Redis")
            .GetResult();

        Assert.True(result.IsSuccessful, $"Application layer violated Clean Architecture: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }

    [Fact]
    public void Contracts_Should_Have_No_Dependency_On_Domain_Or_Implementation_Layers()
    {
        var result = Types.InAssembly(typeof(EventEnvelope).Assembly)
            .ShouldNot()
            .HaveDependencyOnAny(
                DomainNamespace,
                ApplicationNamespace,
                InfrastructureNamespace,
                ApiNamespace,
                WorkersNamespace)
            .GetResult();

        Assert.True(result.IsSuccessful, $"Contracts layer violated isolation: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }

    [Fact]
    public void DomainEntities_Should_Be_Sealed()
    {
        var result = Types.InAssembly(typeof(EventMessage).Assembly)
            .That()
            .ResideInNamespace("EventFlow.Domain.Entities")
            .Should()
            .BeSealed()
            .GetResult();

        Assert.True(result.IsSuccessful, $"Non-sealed domain entities found: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }

    [Fact]
    public void Infrastructure_Should_Not_Depend_On_Api_Or_Workers()
    {
        var result = Types.InAssembly(typeof(EventFlowDbContext).Assembly)
            .ShouldNot()
            .HaveDependencyOnAny(ApiNamespace, WorkersNamespace)
            .GetResult();

        Assert.True(result.IsSuccessful, $"Infrastructure layer depends on host layer: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }

    [Fact]
    public void Controllers_Should_Reside_In_Api_Controllers_Namespace()
    {
        var result = Types.InAssembly(typeof(EventsController).Assembly)
            .That()
            .HaveNameEndingWith("Controller")
            .Should()
            .ResideInNamespace("EventFlow.Api.Controllers")
            .GetResult();

        Assert.True(result.IsSuccessful, $"Controllers outside namespace: {string.Join(", ", result.FailingTypeNames ?? [])}");
    }
}
