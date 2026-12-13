/**
 * This file is part of CamusDB
 *
 * Directory.Build.props turns on runtime async for the net11.0 builds: the compiler marks each async method
 * with MethodImplAttributes.Async and generates no state machine class for it. The net10.0 builds cannot use
 * it and keep the state machines (AsyncStateMachineAttribute). These tests fail when the switch stops
 * reaching a project, or reaches a target framework that cannot run it.
 *
 * These tests run on each target framework and need no server.
 */

using System.Reflection;
using System.Runtime.CompilerServices;
using CamusDB.EntityFrameworkCore;

namespace CamusDB.Client.Tests;

public class TestRuntimeAsync
{
    // MethodImplAttributes.Async exists in .NET 11 only, so the net10.0 build uses the value.
    private const MethodImplAttributes AsyncImplFlag = (MethodImplAttributes)0x2000;

    public static TheoryData<string> Assemblies() => new()
    {
        typeof(CamusConnection).Assembly.GetName().Name!,
        typeof(CamusDBDbContextOptionsExtensions).Assembly.GetName().Name!,
        typeof(TestRuntimeAsync).Assembly.GetName().Name!,
    };

    [Theory]
    [MemberData(nameof(Assemblies))]
    public void AsyncMethodsUseTheFormOfTheTargetFramework(string assemblyName)
    {
        Assembly assembly = AppDomain.CurrentDomain.GetAssemblies().Single(a => a.GetName().Name == assemblyName);

        List<MethodInfo> methods = GetTypes(assembly)
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
            .ToList();

        List<string> runtimeAsync = methods.Where(m => (m.MethodImplementationFlags & AsyncImplFlag) != 0).Select(Describe).ToList();
        List<string> stateMachines = methods.Where(m => m.IsDefined(typeof(AsyncStateMachineAttribute), inherit: false)).Select(Describe).ToList();

#if NET11_0_OR_GREATER
        Assert.Equal(MethodImplAttributes.Async, AsyncImplFlag);
        Assert.NotEmpty(runtimeAsync);
        Assert.Empty(stateMachines);
#else
        Assert.Empty(runtimeAsync);
        Assert.NotEmpty(stateMachines);
#endif
    }

    [Fact]
    public void ExecuteNonQueryAsyncUsesTheFormOfTheTargetFramework()
    {
        MethodInfo method = typeof(CamusCommand).GetMethod(nameof(CamusCommand.ExecuteNonQueryAsync), [typeof(CancellationToken)])!;

#if NET11_0_OR_GREATER
        Assert.True((method.MethodImplementationFlags & MethodImplAttributes.Async) != 0);
        Assert.False(method.IsDefined(typeof(AsyncStateMachineAttribute), inherit: false));
#else
        Assert.True((method.MethodImplementationFlags & AsyncImplFlag) == 0);
        Assert.True(method.IsDefined(typeof(AsyncStateMachineAttribute), inherit: false));
#endif
    }

    private static IEnumerable<Type> GetTypes(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            return ex.Types.Where(t => t is not null)!;
        }
    }

    private static string Describe(MethodInfo method) => $"{method.DeclaringType?.FullName}.{method.Name}";
}
