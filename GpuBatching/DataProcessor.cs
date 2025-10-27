using System;
using System.Linq;
using System.Threading;

namespace GpuBatching
{
    public sealed class DataProcessor
    {
        private static readonly Lazy<DataProcessor> _lazy = new(() => new DataProcessor());
        public static DataProcessor Instance => _lazy.Value;

        private DataProcessor() { }

        public Result[] ProcessData(DataObject[] data)
        {
            if (data == null) throw new ArgumentNullException(nameof(data));
            if (data.Length == 0 || data.Length > 4)
                throw new ArgumentException("Array length must be between 1 and 4.");

            Thread.Sleep(1000); // simulate GPU call

            return data.Select(d => new Result { Id = d.Id }).ToArray();
        }
    }
}
