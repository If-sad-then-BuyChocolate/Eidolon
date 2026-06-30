using System;
using System.Collections.Generic;

namespace Eidolon.Core;

public class FilterNode<T> : IDataflowNode<T, T>
{
    private readonly Func<T, bool> _predicate;
    private readonly List<IDataflowReceiver<T>> _subscribers = [];

    public FilterNode(Func<T, bool> predicate)
    {
        _predicate = predicate ?? throw new ArgumentNullException(nameof(predicate));
    }

    public void ReceivePacket(DiffPacket<T> packet)
    {
        if (_predicate(packet.Payload))
        {
            foreach (var subscriber in _subscribers)
            {
                subscriber.ReceivePacket(packet);
            }
        }
    }

    public void Subscribe(IDataflowReceiver<T> downstreamNode)
    {
        _subscribers.Add(downstreamNode);
    }
}
