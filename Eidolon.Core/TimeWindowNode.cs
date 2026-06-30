using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Eidolon.Core;

/// <summary>
/// Processing-time sliding window. Items are emitted immediately on arrival
/// and retracted after <paramref name="windowSize"/> elapses.
/// </summary>
public sealed class TimeWindowNode<T> : IDataflowNode<T, T>, IDisposable
{
    private readonly TimeSpan _windowSize;
    private IDataflowReceiver<T>? _subscriber;

    private readonly PriorityQueue<DiffPacket<T>, DateTime> _pending = new();
    private readonly object _lock = new();
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _retractorTask;

    public TimeWindowNode(TimeSpan windowSize)
    {
        _windowSize = windowSize;
        _retractorTask = Task.Run(RetractorLoopAsync);
    }

    public void Subscribe(IDataflowReceiver<T> downstreamNode)
    {
        _subscriber = downstreamNode;
    }

    public void ReceivePacket(DiffPacket<T> packet)
    {
        _subscriber?.ReceivePacket(packet);

        if (packet.Multiplicity > 0)
        {
            var fireAt = DateTime.UtcNow + _windowSize;
            lock (_lock)
            {
                _pending.Enqueue(new DiffPacket<T>
                {
                    Payload = packet.Payload,
                    Multiplicity = (short)(-packet.Multiplicity),
                    Lsn = packet.Lsn,
                }, fireAt);
                Monitor.Pulse(_lock);
            }
        }
    }

    private async Task RetractorLoopAsync()
    {
        while (!_cts.IsCancellationRequested)
        {
            TimeSpan waitFor;
            lock (_lock)
            {
                if (_pending.TryPeek(out _, out var next))
                    waitFor = next - DateTime.UtcNow;
                else
                    waitFor = TimeSpan.FromMilliseconds(200);
            }

            if (waitFor > TimeSpan.Zero)
            {
                try { await Task.Delay(waitFor, _cts.Token); }
                catch (OperationCanceledException) { return; }
            }

            List<DiffPacket<T>>? due = null;
            var now = DateTime.UtcNow;
            lock (_lock)
            {
                while (_pending.TryPeek(out _, out var fireAt) && fireAt <= now)
                {
                    due ??= [];
                    due.Add(_pending.Dequeue());
                }
            }

            if (due != null)
                foreach (var r in due)
                    _subscriber?.ReceivePacket(r);
        }
    }

    public void Dispose()
    {
        _cts.Cancel();
        _retractorTask.Wait(TimeSpan.FromSeconds(5));
        _cts.Dispose();
    }
}
