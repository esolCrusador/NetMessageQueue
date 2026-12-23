#if NETSTANDARD2_0
using System.Collections.Concurrent;
using System.Collections.Generic;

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
    // ConcurrentDictionary.Remove(key) instance method is netstandard2.1+;
    // TryRemove has identical semantics in netstandard2.0.
    internal static class NetStandard20ConcurrentDictionaryPolyfill
    {
        public static bool Remove<TKey, TValue>(this ConcurrentDictionary<TKey, TValue> dictionary, TKey key)
            => dictionary.TryRemove(key, out _);

        public static bool Remove<TKey, TValue>(this ConcurrentDictionary<TKey, TValue> dictionary, TKey key, out TValue value)
            => dictionary.TryRemove(key, out value);
    }
}
#endif
