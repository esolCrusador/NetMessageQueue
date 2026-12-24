# NetMessageQueue — agent notes

This repo owns versioning and history for NetMessageQueue. The samples repo
(esolCrusador/NetMessageQueue.Samples) only consumes published packages — never
let it bump its pinned version before the package is live on nuget.org (a
published version can never be replaced, only unlisted).

## Publishing

- Exactly three packages are published, in lockstep version:
  `NetMessageQueue.RabbitMQ` (bundle containing the Abstractions, Core and
  RabbitMQ assemblies, for netstandard2.0/net8.0/net10.0/net11.0),
  `NetMessageQueue.Testing` (depends on the bundle) and
  `NetMessageQueue.AzureServiceBus` (the Azure Service Bus provider; depends
  on the bundle). The Core and Abstractions projects are `IsPackable=false`
  (source-only; their assemblies ship inside the bundle).
- Publish = run `.github/workflows/publish.yml` manually (workflow_dispatch
  with a package picker: bundle / Testing / AzureServiceBus / All); versions
  are lockstep via `Directory.Build.props` (optional dispatch override).
- Authentication is **NuGet Trusted Publishing** (OIDC policy "NetMessageQueue":
  owner `esolCrusador`, repo `NetMessageQueue`, workflow `publish.yml`, scopes
  "Push new packages and package versions", glob patterns
  `NetMessageQueue.RabbitMQ` + `NetMessageQueue.Testing` +
  `NetMessageQueue.AzureServiceBus`). There is no API-key
  secret — do not reintroduce `NUGET_API_KEY`.
- The bundle embeds the Abstractions/Core assemblies via explicit per-TFM
  `<None Pack="true">` items in `NetMessageQueue.RabbitMQ.csproj`, and declares
  explicit PackageReferences mirroring the Core/Abstractions dependency
  versions (project references are `PrivateAssets=all`). Keep the two in sync
  when bumping dependency versions.
- `Microsoft.SourceLink.GitHub` is pinned to 11.0.101 in
  `Directory.Build.props`; older versions fail restore with NU1902
  (GHSA-23fw-v26w-5fgq), so it must not be downgraded casually.

## Commands

- Build: `dotnet build NetMessageQueue.slnx -c Release`
- Fast tests (no Docker): `dotnet test NetMessageQueue.Tests/NetMessageQueue.Tests.csproj -c Release --filter "Category=Fast"`
- Slow tests (Docker/RabbitMQ): same project with `--filter "Category=Slow"`
- Pack: `dotnet pack NetMessageQueue.slnx -c Release -o artifacts\package`
