#if NETSTANDARD2_0
using System;
using System.Collections.Concurrent;

namespace System.Diagnostics.CodeAnalysis
{
    // MaybeNullWhenAttribute is not present in netstandard2.0; polyfill for [MaybeNullWhen] usages.
    internal sealed class MaybeNullWhenAttribute : Attribute
    {
        public MaybeNullWhenAttribute(bool returnValue)
        {
            ReturnValue = returnValue;
        }

        public bool ReturnValue { get; }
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
