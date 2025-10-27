using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace GpuBatching
{
    public class DataProcessorWrapper : IDisposable
    {
        private readonly Channel<(DataObject data, TaskCompletionSource<Result> tcs)> _channel;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _readerTask;

        public DataProcessorWrapper()
        {
            _channel = Channel.CreateUnbounded<(DataObject, TaskCompletionSource<Result>)>();
            _readerTask = Task.Run(ReaderLoopAsync);
        }

        public async Task<Result> ProcessSingleAsync(DataObject data)
        {
            if (data == null) throw new ArgumentNullException(nameof(data));
            var tcs = new TaskCompletionSource<Result>(TaskCreationOptions.RunContinuationsAsynchronously);
            await _channel.Writer.WriteAsync((data, tcs), _cts.Token);

            using var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            using (timeoutCts.Token.Register(() => tcs.TrySetCanceled()))
            {
                try
                {
                    return await tcs.Task.ConfigureAwait(false);
                }
                catch (TaskCanceledException)
                {
                    throw new TimeoutException("Processing took longer than 2 seconds.");
                }
            }
        }

        private async Task ReaderLoopAsync()
        {
            var reader = _channel.Reader;
            while (await reader.WaitToReadAsync(_cts.Token))
            {
                var batch = new List<(DataObject data, TaskCompletionSource<Result> tcs)>();

                if (reader.TryRead(out var first))
                    batch.Add(first);
                else
                    continue;

                while (batch.Count < 4 && reader.TryRead(out var next))
                    batch.Add(next);

                if (batch.Count < 4)
                {
                    try
                    {
                        await Task.Delay(1000, _cts.Token).ConfigureAwait(false);
                    }
                    catch (TaskCanceledException) { }
                }

                while (batch.Count < 4 && reader.TryRead(out var next2))
                    batch.Add(next2);

                try
                {
                    var inputs = new DataObject[batch.Count];
                    for (int i = 0; i < batch.Count; i++) inputs[i] = batch[i].data;

                    var results = DataProcessor.Instance.ProcessData(inputs);

                    for (int i = 0; i < batch.Count; i++)
                        batch[i].tcs.TrySetResult(results[i]);
                }
                catch (Exception ex)
                {
                    foreach (var item in batch)
                        item.tcs.TrySetException(ex);
                }
            }
        }

        public void Dispose()
        {
            _cts.Cancel();
            _channel.Writer.TryComplete();
            try { _readerTask.Wait(2000); } catch { }
            _cts.Dispose();
        }
    }
}
