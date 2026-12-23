# NetMessageQueue

Messaging abstractions for .NET: send events and commands through a single `IMessageQueue` API, with
pluggable providers for **RabbitMQ** and **Azure Service Bus**, plus in-memory test doubles.

## Installation

```powershell
dotnet add package NetMessageQueue.RabbitMQ --version 2.2.1
dotnet add package NetMessageQueue.AzureServiceBus --version 2.2.1
```

## Quick start

```csharp
services.AddMessageQueue();
services.AddRabbitMq("RabbitMQ");
```

> This README is being expanded — see the samples repository for runnable examples.

## License

Apache-2.0. Copyright Boris Sotsky (esolCrusador).
