using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;

namespace NetMessageQueue.Extensions
{
    internal static class ExceptionExtensions
    {
#if !NETSTANDARD2_0
        [DoesNotReturn]
#endif
        public static void Rethrow(this Exception ex) => ExceptionDispatchInfo.Capture(ex).Throw();
    }
}
