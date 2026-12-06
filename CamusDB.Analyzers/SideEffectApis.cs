/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace CamusDB.Analyzers;

/// <summary>
/// The calls that CAMUS004 treats as side effects outside the database. The default list holds HTTP
/// requests that change data, email, message queues and background jobs. A project adds its own APIs in
/// <c>.editorconfig</c> with <see cref="OptionKey"/>: a comma-separated list of type names (every method of
/// the type) or <c>Type.Method</c> names. A <c>T:</c> or <c>M:</c> prefix, as in documentation IDs, is also
/// accepted.
/// </summary>
internal sealed class SideEffectApis
{
    public const string OptionKey = "camusdb.side_effect_apis";

    private static readonly (string Type, string[]? Methods)[] Defaults =
    [
        // HTTP: the methods that send a request that can change data. A GET is not a side effect.
        ("System.Net.Http.HttpClient", ["Send", "SendAsync", "PostAsync", "PutAsync", "PatchAsync", "DeleteAsync",
            "PostAsJsonAsync", "PutAsJsonAsync", "PatchAsJsonAsync"]),

        // Email.
        ("System.Net.Mail.SmtpClient", ["Send", "SendAsync", "SendMailAsync"]),
        ("MailKit.IMailTransport", ["Send", "SendAsync"]),
        ("SendGrid.ISendGridClient", ["SendEmailAsync"]),

        // Message queues and event streams.
        ("Azure.Messaging.ServiceBus.ServiceBusSender", ["SendMessageAsync", "SendMessagesAsync", "ScheduleMessageAsync", "ScheduleMessagesAsync"]),
        ("Azure.Messaging.EventHubs.Producer.EventHubProducerClient", ["SendAsync"]),
        ("Azure.Messaging.EventGrid.EventGridPublisherClient", ["SendEvent", "SendEventAsync", "SendEvents", "SendEventsAsync"]),
        ("Azure.Storage.Queues.QueueClient", ["SendMessage", "SendMessageAsync"]),
        ("Amazon.SQS.IAmazonSQS", ["SendMessageAsync", "SendMessageBatchAsync"]),
        ("Amazon.SimpleNotificationService.IAmazonSimpleNotificationService", ["PublishAsync", "PublishBatchAsync"]),
        ("Google.Cloud.PubSub.V1.PublisherClient", ["PublishAsync"]),
        ("Confluent.Kafka.IProducer`2", ["Produce", "ProduceAsync"]),
        ("RabbitMQ.Client.IModel", ["BasicPublish"]),
        ("RabbitMQ.Client.IChannel", ["BasicPublishAsync"]),
        ("StackExchange.Redis.ISubscriber", ["Publish", "PublishAsync"]),

        // Background jobs.
        ("Hangfire.IBackgroundJobClient", ["Create", "Enqueue", "Schedule"]),
        ("Hangfire.BackgroundJob", ["Enqueue", "Schedule"]),
    ];

    private readonly List<(INamedTypeSymbol Type, HashSet<string>? Methods)> entries;

    private SideEffectApis(List<(INamedTypeSymbol Type, HashSet<string>? Methods)> entries) => this.entries = entries;

    public static SideEffectApis CreateDefaults(Compilation compilation)
    {
        List<(INamedTypeSymbol, HashSet<string>?)> entries = [];

        foreach ((string typeName, string[]? methods) in Defaults)
        {
            if (compilation.GetTypeByMetadataName(typeName) is { } type)
                entries.Add((type, methods is null ? null : new HashSet<string>(methods, StringComparer.Ordinal)));
        }

        return new SideEffectApis(entries);
    }

    /// <summary>The defaults plus the APIs that <paramref name="configured"/> (the option value) names.</summary>
    public SideEffectApis WithConfigured(Compilation compilation, string configured)
    {
        List<(INamedTypeSymbol, HashSet<string>?)> combined = [.. entries];

        foreach (string raw in configured.Split([',', ';'], StringSplitOptions.RemoveEmptyEntries))
        {
            string entry = raw.Trim();
            bool typeOnly = false;
            bool methodOnly = false;

            if (entry.StartsWithOrdinal("T:"))
            {
                entry = entry.Substring(2);
                typeOnly = true;
            }
            else if (entry.StartsWithOrdinal("M:"))
            {
                entry = entry.Substring(2);
                methodOnly = true;
            }

            if (entry.Length == 0)
                continue;

            if (!methodOnly && compilation.GetTypeByMetadataName(entry) is { } type)
            {
                combined.Add((type, null));
                continue;
            }

            int dot = entry.LastIndexOf('.');
            if (typeOnly || dot <= 0 || dot == entry.Length - 1)
                continue;

            if (compilation.GetTypeByMetadataName(entry.Substring(0, dot)) is { } owner)
                combined.Add((owner, new HashSet<string>(StringComparer.Ordinal) { entry.Substring(dot + 1) }));
        }

        return new SideEffectApis(combined);
    }

    public bool IsSideEffect(IInvocationOperation invocation)
    {
        IMethodSymbol method = invocation.Declared();
        ITypeSymbol? extendedType = method.IsExtensionMethod && method.Parameters.Length > 0 ? method.Parameters[0].Type : null;

        foreach ((INamedTypeSymbol type, HashSet<string>? methods) in entries)
        {
            if (methods is not null && !methods.Contains(method.Name))
                continue;

            if (method.ContainingType.IsOrInherits(type) || extendedType.IsOrInherits(type))
                return true;
        }

        return false;
    }
}
