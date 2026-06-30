using System;
using System.Collections.Generic;

namespace Eidolon.Core;

public class EventTimeWindowNode<T> : IDataflowNode<T, T>
{
    private readonly TimeSpan _windowSize;
    private readonly Func<T, DateTime> _timeExtractor;
    private IDataflowReceiver<T>? _subscriber;

    // All mutable state is guarded by _lock.
    private readonly object _lock = new();
    private DateTime _currentWatermark = DateTime.MinValue;
    private readonly PriorityQueue<DiffPacket<T>, DateTime> _retractionQueue = new();

    public EventTimeWindowNode(TimeSpan windowSize, Func<T, DateTime> timeExtractor)
    {
        _windowSize = windowSize;
        _timeExtractor = timeExtractor;
    }

    public void Subscribe(IDataflowReceiver<T> downstreamNode)
    {
        _subscriber = downstreamNode;
    }

    public void ReceivePacket(DiffPacket<T> packet)
    {
        if (_subscriber == null) return;

        List<DiffPacket<T>>? toEmit = null;

        lock (_lock)
        {
            var eventTime = _timeExtractor(packet.Payload);

            if (eventTime > _currentWatermark)
                _currentWatermark = eventTime;

            if (packet.Multiplicity > 0)
            {
                _retractionQueue.Enqueue(new DiffPacket<T>
                {
                    Payload = packet.Payload,
                    Multiplicity = (short)(-packet.Multiplicity),
                    Lsn = packet.Lsn,
                }, eventTime.Add(_windowSize));
            }

            // Drain all retractions whose window has closed.
            while (_retractionQueue.TryPeek(out _, out var nextTime) && nextTime <= _currentWatermark)
            {
                toEmit ??= [];
                toEmit.Add(_retractionQueue.Dequeue());
            }
        }

        // Emit outside the lock to avoid holding it during downstream calls.
        if (toEmit != null)
            foreach (var r in toEmit)
                _subscriber.ReceivePacket(r);

        _subscriber.ReceivePacket(packet);
    }
}
