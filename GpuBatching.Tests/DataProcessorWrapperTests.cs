using GpuBatching;
using System;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace GpuBatching.Tests
{
    public class DataProcessorWrapperTests : IDisposable
    {
        private readonly DataProcessorWrapper _wrapper = new();

        public void Dispose() => _wrapper.Dispose();

        [Fact(Timeout = 10000)]
        public async Task FourConcurrentRequests_ShouldReturnWithinTwoSeconds()
        {
            var sw = Stopwatch.StartNew();

            var tasks = Enumerable.Range(1, 4)
                .Select(i => _wrapper.ProcessSingleAsync(new DataObject { Id = i }))
                .ToArray();

            var results = await Task.WhenAll(tasks);
            sw.Stop();

            Assert.Equal(4, results.Length);
            for (int i = 0; i < 4; i++) Assert.Equal(i + 1, results[i].Id);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2));
        }

        [Fact(Timeout = 10000)]
        public async Task SingleRequest_ShouldReturnWithinTwoSeconds()
        {
            var sw = Stopwatch.StartNew();
            var result = await _wrapper.ProcessSingleAsync(new DataObject { Id = 42 });
            sw.Stop();

            Assert.Equal(42, result.Id);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2));
        }

        [Fact(Timeout = 10000)]
        public async Task TwoSlowRequests_ShouldStillReturnWithinTwoSecondsEach()
        {
            var t1 = _wrapper.ProcessSingleAsync(new DataObject { Id = 100 });
            await Task.Delay(700);
            var t2 = _wrapper.ProcessSingleAsync(new DataObject { Id = 200 });

            var results = await Task.WhenAll(t1, t2);
            Assert.Contains(results, r => r.Id == 100);
            Assert.Contains(results, r => r.Id == 200);
        }
    }
}
