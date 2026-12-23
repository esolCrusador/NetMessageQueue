#if NETSTANDARD2_0
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace System.Runtime.CompilerServices
{
    // Polyfills required to use modern C# features (required members, init-only setters)
    // when targeting netstandard2.0 with a current compiler.
    internal sealed class RequiredMemberAttribute : Attribute
    {
    }

    internal sealed class CompilerFeatureRequiredAttribute : Attribute
    {
        public CompilerFeatureRequiredAttribute(string featureName)
        {
            FeatureName = featureName;
        }

        public string FeatureName { get; }

        public bool IsOptional { get; set; }
    }

    internal sealed class IsExternalInit
    {
    }
}

namespace System.Collections.Generic
{
    // KeyValuePair deconstruction and Dictionary.GetValueOrDefault are .NET Core 3.0+ /
    // netstandard2.1+ APIs; provide compatible shims for netstandard2.0.
    internal static class NetStandard20DictionaryPolyfill
    {
        public static void Deconstruct<TKey, TValue>(this KeyValuePair<TKey, TValue> kvp, out TKey key, out TValue value)
        {
            key = kvp.Key;
            value = kvp.Value;
        }

        public static TValue? GetValueOrDefault<TKey, TValue>(this IReadOnlyDictionary<TKey, TValue> dictionary, TKey key)
            => dictionary.TryGetValue(key, out var value) ? value : default;

        public static TValue GetValueOrDefault<TKey, TValue>(this IReadOnlyDictionary<TKey, TValue> dictionary, TKey key, TValue defaultValue)
            => dictionary.TryGetValue(key, out var value) ? value : defaultValue;
    }
}

namespace System.Collections.Concurrent
{
    // ConcurrentDictionary.TryRemove(KeyValuePair) is a netstandard2.1+ API;
    // ICollection<KeyValuePair<,>>.Remove has identical conditional-remove semantics.
    internal static class NetStandard20ConcurrentDictionaryPolyfill
    {
        public static bool TryRemove<TKey, TValue>(this ConcurrentDictionary<TKey, TValue> dictionary, KeyValuePair<TKey, TValue> item)
            => ((ICollection<KeyValuePair<TKey, TValue>>)dictionary).Remove(item);
    }
}

namespace System.Threading
{
    // SemaphoreSlim.WaitAsync(CancellationToken) and CancellationTokenSource.CancelAsync()
    // are not present in netstandard2.0; provide compatible shims for those call sites.
    internal static class NetStandard20SemaphorePolyfill
    {
        public static Task WaitAsync(this SemaphoreSlim semaphore, CancellationToken cancellationToken)
            => semaphore.WaitAsync(Timeout.Infinite, cancellationToken);

        public static Task CancelAsync(this CancellationTokenSource source)
        {
            source.Cancel();
            return Task.CompletedTask;
        }
    }
}
#endif
