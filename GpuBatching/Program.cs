using System;   
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace GpuBatching
{
    public static class Program
    {
        public static async Task Main()
        {
            Console.WriteLine("=== GPU Batching Simulation ===\n");

            using var wrapper = new DataProcessorWrapper();

            var sw = Stopwatch.StartNew();

            // Simulate 4 worker threads sending data at different times
            var tasks = new[]
            {
                Task.Run(async () =>
                {
                    await Task.Delay(0);
                    Console.WriteLine("Worker 1 sending DataObject 1");
                    var r = await wrapper.ProcessSingleAsync(new DataObject { Id = 1 });
                    Console.WriteLine($"Worker 1 received Result {r.Id}");
                }),

                Task.Run(async () =>
                {
                    await Task.Delay(300);
                    Console.WriteLine("Worker 2 sending DataObject 2");
                    var r = await wrapper.ProcessSingleAsync(new DataObject { Id = 2 });
                    Console.WriteLine($"Worker 2 received Result {r.Id}");
                }),

                Task.Run(async () =>
                {
                    await Task.Delay(600);
                    Console.WriteLine("Worker 3 sending DataObject 3");
                    var r = await wrapper.ProcessSingleAsync(new DataObject { Id = 3 });
                    Console.WriteLine($"Worker 3 received Result {r.Id}");
                }),

                Task.Run(async () =>
                {
                    await Task.Delay(900);
                    Console.WriteLine("Worker 4 sending DataObject 4");
                    var r = await wrapper.ProcessSingleAsync(new DataObject { Id = 4 });
                    Console.WriteLine($"Worker 4 received Result {r.Id}");
                })
            };

            await Task.WhenAll(tasks);

            sw.Stop();
            Console.WriteLine($"\nAll completed in {sw.ElapsedMilliseconds} ms.");

            Console.WriteLine("\nPress any key to exit...");
            Console.ReadKey();
        }
    }
}
