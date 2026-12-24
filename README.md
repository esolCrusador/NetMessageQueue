# NetMessageQueue

**NetMessageQueue** is a .NET messaging library with a tiny surface area: publish **events** to every interested consumer or **commands** to a single handler, and let the library deal with topics, queues, routing, retries, and dead-lettering underneath. It ships a **RabbitMQ** provider and an in-memory **testing fake** so consumer code can be tested without any broker.

```csharp
await queue.SendEvent(new OrderCreated("123"));   // broadcast to all subscribers
await queue.SendCommand(new PlaceOrder("123", 2)); // delivered to a single handler
```

## Install

Three packages, versioned in lockstep:

| Package | What it is |
|---|---|
| `NetMessageQueue.RabbitMQ` | The library: abstractions (`IMessageQueue`, handler interfaces, attributes, sessions), core runtime, and the RabbitMQ provider — all in one package |
| `NetMessageQueue.Testing` | In-memory test doubles (fake message queue/consumer) for testing consumer code without a broker |
| `NetMessageQueue.AzureServiceBus` | Azure Service Bus provider (depends on the bundle package for the core assemblies) |

```bash
dotnet add package NetMessageQueue.RabbitMQ --version 2.2.7
```

Both packages target `netstandard2.0`, `net8.0`, `net10.0`, and `net11.0`.

## Quick start (RabbitMQ)

```csharp
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using NetMessageQueue;
using NetMessageQueue.Abstractions;
using NetMessageQueue.RabbitMQ;

var configuration = new ConfigurationBuilder()
    .AddInMemoryCollection(new Dictionary<string, string?>
    {
        ["RabbitMQ:Connection:Host"] = "localhost",
        ["RabbitMQ:Connection:Port"] = "5672",
        ["RabbitMQ:Connection:VirtualHost"] = "/"
    })
    .Build();

var services = new ServiceCollection();
services.AddLogging();
services.AddSingleton<IConfiguration>(configuration);
services.AddMessageQueue();
services.AddRabbitMq("RabbitMQ");

services.AddEventMessageHandler<OrderCreatedHandler>();
services.AddCommandMessageHandler<PlaceOrderHandler>();

await using var provider = services.BuildServiceProvider();

// Starts consuming (with a generic host, AddMessageQueue's hosted service does this for you).
await provider.GetRequiredService<IMessageConsumer>().Initialize(default);

var queue = provider.GetRequiredService<IMessageQueue>();
await queue.SendEvent(new OrderCreated("123"));
await queue.SendCommand(new PlaceOrder("123", 2));
```

Message and handler types are plain classes/records — handlers implement the typed interfaces and are registered with `AddEventMessageHandler<T>()` / `AddCommandMessageHandler<T>()`:

```csharp
public sealed record OrderCreated(string OrderId);

public sealed class OrderCreatedHandler : IEventMessageHandler<OrderCreated>
{
    public Task Handle(OrderCreated message, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Order created: {message.OrderId}");
        return Task.CompletedTask;
    }
}
```

**Working example:** [NetMessageQueue.Samples/tree/main/samples/01-minimal-rabbitmq](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/01-minimal-rabbitmq)

## Events, commands, broadcast, and subscriptions

- **Events** (`SendEvent` / `SendEvents`) are published to a topic; every subscriber gets a copy.
- **Commands** (`SendCommand` / `SendCommands`) go to a single queue; competing consumers share the load.
- Handler classes can carry `[Subscription(Name = "...", Prefix = "...", Postfix = "...")]` to pin a queue/subscription name instead of the service-derived default.
- `[Broadcast]` on a command handler gives every instance its own queue (fan-out instead of competing consumption); the per-instance suffix comes from `RabbitMQConfiguration.InstanceId`.

Consumers dispatch by exact payload type: every handler registered for that type is invoked.

**Working example:** [NetMessageQueue.Samples/tree/main/samples/02-handler-dispatch](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/02-handler-dispatch), [NetMessageQueue.Samples/tree/main/samples/04-broadcast](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/04-broadcast)

## Failures, retries, and dead letters

Publishers retry failed sends with configurable delays (`RabbitMQConfiguration.SendingRetries`). When a handler fails, the RabbitMQ consumer republishes the whole message to the same queue after the remaining `AckTimeout` (30s by default), incrementing the `x-redelivery-count` header; after `MaxDeliveryCount` attempts the message is published to a dead-letter queue (`<subscription>-deadletter`), from where it can be republished with `RabbitMqMessageQueue.RepublishErrorQueues(filter, cancellationToken)`.

Because RabbitMQ redelivers the whole message, **all** handlers for the type run again on redelivery (the testing fake, like the Azure provider in the source repo, retries only the handlers that failed). Delivery is **at-least-once**: a publish that succeeded broker-side but failed client-side may be duplicated, so handlers should be idempotent.

**Working example:** [NetMessageQueue.Samples/tree/main/samples/03-failure-retry-deadletter](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/03-failure-retry-deadletter)

## Aggregated events (sessions)

`IMessageQueueSession` lets a unit of work accumulate events and commands in memory and publish them in one flush — nothing reaches the broker until you say so. Register aggregators to fold many small events into a single aggregated message, which cuts traffic and, flushed from a persist/commit callback, keeps publishing atomic with your state change instead of firing mid-workflow:

```csharp
services.AddMessageQueueSession();
services.AddMessageAggregator<PlannedEvent, PlannedEventsBatch>(
    static (batch, message) => batch.Events.Add(message));

using var scope = provider.CreateScope();
var session = scope.ServiceProvider.GetRequiredService<IMessageQueueSession>();

session.SendEvent(new PlannedEvent("created"));
session.SendEvent(new PlannedEvent("priced"));
session.SendEvent(new PlannedEvent("published"));

await session.FlushMessages(); // one aggregated publish; dispose also flushes
```

**Working example:** [NetMessageQueue.Samples/tree/main/samples/05-aggregated-session](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/05-aggregated-session), [NetMessageQueue.Samples/tree/main/samples/06-session-flush-on-persist](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/06-session-flush-on-persist)

## Testing without a broker

`NetMessageQueue.Testing` provides `FakeMessageQueue`: a real `IMessageQueue`/`IMessageConsumer` pair backed by an in-memory collection, with the same dispatch semantics as the broker providers (plus retry-only-the-failed-handlers, mirroring the Azure provider).

```csharp
var services = new ServiceCollection();
var fake = services.AddFakeMessageQueue(); // pullAutomatically: true for publish-triggered dispatch
services.AddEventMessageHandler<OrderCreatedHandler>();
var provider = services.BuildServiceProvider();
provider.GetRequiredService<FakeMessageQueueInitializer>(); // copies DI handlers into the fake

await fake.SendEvent(new OrderCreated("123"));
await fake.HandleNext();          // or TryHandleNext() / HandleAll()
```

**Working example:** [NetMessageQueue.Samples/tree/main/samples/07-testing-with-fakes](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/07-testing-with-fakes)

## Configuration

Common options (`AddMessageQueue`): `AckTimeout` (30s; also the redelivery delay after a handler failure), `HandleRealtime` polling (true), `PrefechCount` per queue (20), `MaxConcurrentMessages` (100).

RabbitMQ options: `Connection` (`Host`, `Port` 5672, `ManagementPort` 15672, `User`, `Password`, `VirtualHost` `/`, `UseSsl`), `SendersPool` (5), `SendingParallelism` (20), `SendingRetries` (defaults to 100ms, 1s, 3s when unset), `MaxDeliveryCount` (20), `InstanceId` (random per-process suffix for broadcast queues), and `ServicesRemap` (rename the service segment used in topic/queue names).

## Samples

| Sample | What it shows |
|---|---|
| [01-minimal-rabbitmq](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/01-minimal-rabbitmq) | Send/handle an event and a command on a real broker |
| [02-handler-dispatch](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/02-handler-dispatch) | Event fan-out vs single-handler commands, `[Subscription]` naming |
| [03-failure-retry-deadletter](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/03-failure-retry-deadletter) | Handler failure, redelivery, dead-lettering |
| [04-broadcast](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/04-broadcast) | `[Broadcast]` commands reaching every instance |
| [05-aggregated-session](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/05-aggregated-session) | `IMessageQueueSession`: accumulate, aggregate, flush once |
| [06-session-flush-on-persist](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/06-session-flush-on-persist) | Flush-on-commit: publish atomically with persistence |
| [07-testing-with-fakes](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/07-testing-with-fakes) | Testing the same handler through the in-memory fake |
| [08-webshop-reporting](https://github.com/esolCrusador/NetMessageQueue.Samples/tree/main/samples/08-webshop-reporting) | ASP.NET Core shop: orders publish events, a reporting service aggregates them with a session into a report |

## Limitations

- Delivery is at-least-once; there are no publisher confirms and no cross-process exactly-once guarantees — make handlers idempotent.
- Message ordering is not guaranteed.
- Delayed publishing (`SendEvent(message, delay)`) is not supported by the RabbitMQ provider and throws `NotSupportedException`; the testing fake supports it.
- `null` payloads are not supported.
- The Azure Service Bus provider ships as the separate `NetMessageQueue.AzureServiceBus` package (it depends on the bundle package rather than being embedded in it).

## What's new in 2.2.7

`AddRabbitMq` now also registers `IMessageConsumer` with `TryAddSingleton` (previously only `IMessageQueue` did): if you pre-register an `IMessageConsumer` — for example the testing fake, which implements both interfaces — your registration wins and the real RabbitMQ consumer is never constructed (in tests this also means no broker connection at startup). No behavior change when nothing is pre-registered.

## What's new in 2.2.6

`AddRabbitMq` now registers `IMessageQueue` with `TryAddSingleton` (mirroring the Azure provider): if you pre-register an `IMessageQueue` — for example the testing fake — your registration wins and publishing goes to it instead of the RabbitMQ sender. The consumer and client registrations are unchanged. No behavior change when nothing is pre-registered.

## What's new in 2.2.5

The Azure Service Bus provider is now published as the third package, `NetMessageQueue.AzureServiceBus`, versioned in lockstep with the bundle and Testing packages. It depends on the `NetMessageQueue.RabbitMQ` bundle for the core assemblies and brings its own `Azure.Messaging.ServiceBus` dependency. No functional changes to the existing packages.

## What's new in 2.2.4

Documentation only: the sample table above now includes sample 08 (ASP.NET Core webshop reporting). No functional changes.

## What's new in 2.2.3

Repository metadata now points at the renamed `NetMessageQueue` GitHub repository, and the package is published through a recreated NuGet Trusted Publishing policy for the new repo name. No functional changes.

## What's new in 2.2.2

RabbitMQ 4.x compatibility: broadcast subscriptions (events and commands) now declare durable queues and exchanges. RabbitMQ 4.x rejects transient (non-durable, non-exclusive) queues unless the deprecated `transient_nonexcl_queues` feature flag is enabled, which previously made broadcast subscription creation fail against RabbitMQ 4.x brokers. Cleanup semantics are unchanged (auto-delete and idle expiry still apply). Also, if a consumer loop exits before its first successful subscription, `Initialize` now faults as canceled instead of hanging.

## What's new in 2.2.1

First public release on NuGet, as two packages: `NetMessageQueue.RabbitMQ` (the abstractions, core runtime, and RabbitMQ provider assemblies in a single package) and `NetMessageQueue.Testing`. The library was renamed from `EsoTech.MessageQueue.*` to `NetMessageQueue.*` before the first publish, so there is nothing to migrate from a published package; note the minimum target framework is now `netstandard2.0` (the old `netstandard2.1` assets are gone). This release also fixes several latent issues: envelope `MessageId` now survives serialization, malformed envelopes are rejected strictly, generic payload converters no longer collide in the converter cache, the testing fake correctly retries only failed handlers, and configured RabbitMQ `SendingRetries` now replace (rather than merge with) the defaults.

## Author and license

Created and maintained by **Boris Sotsky** ([esolCrusador](https://github.com/esolCrusador)). Licensed under the **Apache License 2.0** — see [LICENSE](LICENSE).
