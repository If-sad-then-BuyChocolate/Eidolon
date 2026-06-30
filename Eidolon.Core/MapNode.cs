using System;
using System.Collections.Generic;

namespace Eidolon.Core;

public class MapNode<TIn, TOut> : IDataflowNode<TIn, TOut>
{
    private readonly Func<TIn, TOut> _mapFunc;
    private readonly List<IDataflowReceiver<TOut>> _subscribers = [];

    public MapNode(Func<TIn, TOut> mapFunc)
    {
        _mapFunc = mapFunc ?? throw new ArgumentNullException(nameof(mapFunc));
    }

    public void ReceivePacket(DiffPacket<TIn> packet)
    {
        var mappedPayload = _mapFunc(packet.Payload);
        var mappedPacket = new DiffPacket<TOut>
        {
            Payload = mappedPayload,
            Multiplicity = packet.Multiplicity,
            Lsn = packet.Lsn
        };

        foreach (var subscriber in _subscribers)
        {
            subscriber.ReceivePacket(mappedPacket);
        }
    }

    public void Subscribe(IDataflowReceiver<TOut> downstreamNode)
    {
        _subscribers.Add(downstreamNode);
    }
}
