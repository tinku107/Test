using NUnit.Framework;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Runtime.InteropServices.ComTypes;

namespace DataProcessorTest.Tests
{
    [TestFixture]
    public class DataProcessorWrapperTests
    {
        [Test]
        public void SingleItem_Processes()
        {
            var wrapper = new DataProcessorWrapper();
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();

            var result = wrapper.Process(new DataObject());

            stopwatch.Stop();
            Assert.That(stopwatch.ElapsedMilliseconds, Is.LessThan(2000));

            wrapper.Dispose();
        }

        [Test]
        public void MultipleThreads_ConcurrentProcess()
        {
            var wrapper = new DataProcessorWrapper();
            var results = new Result[4];
            var tasks = new Task[4];
            var exceptions = new List<Exception>();
            var countdown = new CountdownEvent(4);

            for (int i = 0; i < 4; i++)
            {
                int index = i;
                tasks[i] = Task.Run(() =>
                {
                    try
                    {
                        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
                        results[index] = wrapper.Process(new DataObject());
                        stopwatch.Stop();
                        Assert.That(stopwatch.ElapsedMilliseconds, Is.LessThan(2000));
                    }
                    catch (Exception ex)
                    {
                        lock (exceptions) exceptions.Add(ex);
                    }
                    finally
                    {
                        countdown.Signal();
                    }
                });
            }

            countdown.Wait(5000);
            Task.WaitAll(tasks, 5000);

            Assert.That(exceptions.Count, Is.EqualTo(0));
            Assert.That(results, Is.Not.Empty);

            wrapper.Dispose();
        }
    }
}
