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
/// <c>.editorconfig</c> with <see cref="OptionKey"/>, in the syntax of <see cref="ApiList"/>.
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

    private readonly ApiList apis;

    private SideEffectApis(ApiList apis) => this.apis = apis;

    public static SideEffectApis CreateDefaults(Compilation compilation) => new(ApiList.FromDefaults(compilation, Defaults));

    /// <summary>The defaults plus the APIs that <paramref name="configured"/> (the option value) names.</summary>
    public SideEffectApis WithConfigured(Compilation compilation, string configured)
        => new(apis.Concat(ApiList.Parse(compilation, configured)));

    public bool IsSideEffect(IInvocationOperation invocation) => apis.Contains(invocation.Declared());
}
