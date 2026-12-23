using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;

namespace NetMessageQueue.RabbitMQ.Services
{
    /// <summary>
    /// Minimal Parallel.ForEachAsync replacement usable on netstandard2.0
    /// (Parallel.ForEachAsync is .NET 6+ only). Throttles concurrent bodies
    /// with a semaphore and propagates the first failure unwrapped.
    /// </summary>
    internal static class ParallelHelper
    {
        public static async Task ForEachAsync<TSource>(IEnumerable<TSource> source, ParallelOptions options, Func<TSource, CancellationToken, ValueTask> body)
        {
            var tasks = new List<Task>();
            using var throttling = new SemaphoreSlim(options.MaxDegreeOfParallelism <= 0 ? Environment.ProcessorCount : options.MaxDegreeOfParallelism);
            var cancellationToken = options.CancellationToken;

            try
            {
                foreach (var item in source)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await throttling.WaitAsync(cancellationToken);
                    tasks.Add(Task.Run(async () =>
                    {
                        try
                        {
                            await body(item, cancellationToken).ConfigureAwait(false);
                        }
                        finally
                        {
                            throttling.Release();
                        }
                    }));
                }
            }
            catch
            {
                try
                {
                    await Task.WhenAll(tasks);
                }
                catch
                {
                    // Preserve the original failure; in-flight bodies are drained above.
                }

                throw;
            }

            try
            {
                await Task.WhenAll(tasks);
            }
            catch (AggregateException ex) when (ex.InnerException != null)
            {
                ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
                throw;
            }
        }
    }
}
