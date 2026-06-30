using System;
using System.Linq;
using System.Threading.Tasks;
using Xunit;
using Eidolon.Core;

namespace Eidolon.Tests;

public class TimeWindowTests
{
    record SensorReading(int Id, double Value);

    [Fact]
    public async Task SlidingWindow_RetractsItemsAfterDelay()
    {
        // Arrange
        var windowSize = TimeSpan.FromMilliseconds(500);
        var windowNode = new TimeWindowNode<SensorReading>(windowSize);
        var sink = new MemorySinkNode<SensorReading>();
        
        windowNode.Subscribe(sink);

        var reading = new SensorReading(1, 23.5);

        // Act - Insert into window
        windowNode.ReceivePacket(new DiffPacket<SensorReading> { Payload = reading, Multiplicity = 1, Lsn = 1 });

        // Assert - Immediately present
        var state = sink.GetCurrentState().ToList();
        Assert.Single(state);
        Assert.Contains(reading, state);

        // Act - Wait for window to expire
        await Task.Delay(800);

        // Assert - Should be automatically retracted!
        state = sink.GetCurrentState().ToList();
        Assert.Empty(state);
    }

    record EventTelemetry(int Id, DateTime Timestamp, double Value);

    [Fact]
    public void EventTimeWindow_RetractsItemsBasedOnWatermark()
    {
        // Arrange
        var windowSize = TimeSpan.FromMinutes(5);
        var windowNode = new EventTimeWindowNode<EventTelemetry>(windowSize, e => e.Timestamp);
        var sink = new MemorySinkNode<EventTelemetry>();
        
        windowNode.Subscribe(sink);

        var t1 = new DateTime(2026, 1, 1, 10, 0, 0); // 10:00:00
        var e1 = new EventTelemetry(1, t1, 42.0);

        // Act - Insert into window
        windowNode.ReceivePacket(new DiffPacket<EventTelemetry> { Payload = e1, Multiplicity = 1, Lsn = 1 });

        // Assert - Immediately present
        var state = sink.GetCurrentState().ToList();
        Assert.Single(state);

        // Act - Insert another event at 10:04:00 (within window)
        var t2 = new DateTime(2026, 1, 1, 10, 4, 0);
        var e2 = new EventTelemetry(2, t2, 45.0);
        windowNode.ReceivePacket(new DiffPacket<EventTelemetry> { Payload = e2, Multiplicity = 1, Lsn = 2 });

        // Assert - Both present
        state = sink.GetCurrentState().ToList();
        Assert.Equal(2, state.Count);

        // Act - Insert event at 10:06:00 (advances watermark, e1 should be retracted!)
        // Window is 5 minutes. e1 was at 10:00. Its retraction is scheduled for 10:05.
        // The new watermark will be 10:06, which >= 10:05, so e1 should be retracted!
        var t3 = new DateTime(2026, 1, 1, 10, 6, 0);
        var e3 = new EventTelemetry(3, t3, 40.0);
        windowNode.ReceivePacket(new DiffPacket<EventTelemetry> { Payload = e3, Multiplicity = 1, Lsn = 3 });

        // Assert - e1 retracted, e2 and e3 remain
        state = sink.GetCurrentState().ToList();
        Assert.Equal(2, state.Count);
        Assert.DoesNotContain(e1, state);
        Assert.Contains(e2, state);
        Assert.Contains(e3, state);
    }
}
