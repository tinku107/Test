using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace DataProcessorTest.Tests
{
    public class DataObject { }
    public class Result { }

    public sealed class DataProcessor
    {
        private static readonly Lazy<DataProcessor> _lazy = new(() => new DataProcessor());
        private readonly object _gpuLock = new();

        private DataProcessor() { }

        public static DataProcessor Instance => _lazy.Value;

        public Result ProcessData(DataObject[] data)
        {
            if (data == null) throw new ArgumentNullException(nameof(data));
            if (data.Length < 1 || data.Length > 4) throw new ArgumentOutOfRangeException(nameof(data), "Batch size must be between 1 and 4");

            lock (_gpuLock)
            {
                Thread.Sleep(1000);
                return new Result();
            }
        }
    }

    public sealed class DataProcessorWrapper : IDisposable
    {
        private sealed class Request
        {
            public DataObject Data = null!;
            public TaskCompletionSource<Result> Tcs = null!;
        }

        private readonly ConcurrentQueue<Request> _queue = new();
        private readonly AutoResetEvent _signal = new(false);
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _worker;
        private volatile bool _disposed;

        private const int MaxBatchSize = 4;

        public DataProcessorWrapper()
        {
            _worker = Task.Run(ProcessLoopAsync);
        }

        public Result Process(DataObject data)
        {
            if (data is null) throw new ArgumentNullException(nameof(data));
            if (_disposed) throw new ObjectDisposedException(nameof(DataProcessorWrapper));

            var req = new Request
            {
                Data = data,
                Tcs = new TaskCompletionSource<Result>(TaskCreationOptions.RunContinuationsAsynchronously)
            };

            _queue.Enqueue(req);
            _signal.Set();

            if (req.Tcs.Task.Wait(TimeSpan.FromSeconds(2)))
            {
                return req.Tcs.Task.GetAwaiter().GetResult();
            }

            throw new TimeoutException("Processing took longer than 2 seconds");
        }

        private async Task ProcessLoopAsync()
        {
            var token = _cts.Token;

            try
            {
                while (!token.IsCancellationRequested)
                {
                    _signal.WaitOne(200);

                    if (token.IsCancellationRequested) break;

                    var batch = new Request[MaxBatchSize];
                    var count = 0;

                    while (count < MaxBatchSize && _queue.TryDequeue(out var req))
                    {
                        batch[count++] = req;
                    }

                    if (count == 0) continue;

                    var dataBatch = new DataObject[count];
                    for (int i = 0; i < count; i++) dataBatch[i] = batch[i].Data;

                    Result result;
                    try
                    {
                        result = DataProcessor.Instance.ProcessData(dataBatch);
                    }
                    catch (Exception ex)
                    {
                        for (int i = 0; i < count; i++)
                            batch[i].Tcs.TrySetException(ex);
                        continue;
                    }

                    for (int i = 0; i < count; i++)
                        batch[i].Tcs.TrySetResult(result);
                }
            }
            catch (OperationCanceledException) { }
            finally
            {
                while (_queue.TryDequeue(out var remaining))
                    remaining.Tcs.TrySetException(new ObjectDisposedException(nameof(DataProcessorWrapper)));
            }
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;

            _cts.Cancel();
            _signal.Set();

            try { _worker.Wait(1000); } catch { }

            _cts.Dispose();
            _signal.Dispose();
        }
    }
}
