using System;
using System.Collections.Generic;

namespace Eidolon.Core;

public class JoinNode<TLeft, TRight, TKey, TOut> : IDataflowNode<TLeft, TOut>
    where TKey : notnull
    where TLeft : notnull
    where TRight : notnull
{
    private readonly Func<TLeft, TKey> _leftKeySelector;
    private readonly Func<TRight, TKey> _rightKeySelector;
    private readonly Func<TLeft, TRight, TOut> _resultSelector;

    private readonly Arrangement<TKey, TLeft> _leftArrangement;
    private readonly Arrangement<TKey, TRight> _rightArrangement;

    private readonly List<IDataflowReceiver<TOut>> _subscribers = [];

    // Initialized inline so the array is ready before the constructor body runs.
    private readonly object[] _joinLocks = CreateLocks();
    private static object[] CreateLocks()
    {
        var locks = new object[256];
        for (int i = 0; i < locks.Length; i++) locks[i] = new object();
        return locks;
    }
    private object GetJoinLock(TKey key) => _joinLocks[(key.GetHashCode() & 0x7FFFFFFF) % 256];

    public IDataflowReceiver<TRight> RightReceiver { get; }

    public JoinNode(
        Func<TLeft, TKey> leftKeySelector,
        Func<TRight, TKey> rightKeySelector,
        Func<TLeft, TRight, TOut> resultSelector,
        IStateStore<TKey, Dictionary<TLeft, short>> leftStateStore,
        IStateStore<TKey, Dictionary<TRight, short>> rightStateStore)
    {
        _leftKeySelector = leftKeySelector;
        _rightKeySelector = rightKeySelector;
        _resultSelector = resultSelector;

        _leftArrangement = new Arrangement<TKey, TLeft>(leftStateStore);
        _rightArrangement = new Arrangement<TKey, TRight>(rightStateStore);

        RightReceiver = new RightInputReceiver(this);
    }

    public void ReceivePacket(DiffPacket<TLeft> packet)
    {
        var key = _leftKeySelector(packet.Payload);
        lock (GetJoinLock(key))
        {
            _leftArrangement.Add(key, packet.Payload, packet.Multiplicity);
            foreach (var match in _rightArrangement.GetValues(key))
            {
                Emit(new DiffPacket<TOut>
                {
                    Payload = _resultSelector(packet.Payload, match.Payload),
                    Multiplicity = (short)(packet.Multiplicity * match.Multiplicity),
                    Lsn = packet.Lsn,
                });
            }
        }
    }

    private void ReceiveRightPacket(DiffPacket<TRight> packet)
    {
        var key = _rightKeySelector(packet.Payload);
        lock (GetJoinLock(key))
        {
            _rightArrangement.Add(key, packet.Payload, packet.Multiplicity);
            foreach (var match in _leftArrangement.GetValues(key))
            {
                Emit(new DiffPacket<TOut>
                {
                    Payload = _resultSelector(match.Payload, packet.Payload),
                    Multiplicity = (short)(packet.Multiplicity * match.Multiplicity),
                    Lsn = packet.Lsn,
                });
            }
        }
    }

    public void Subscribe(IDataflowReceiver<TOut> downstreamNode) =>
        _subscribers.Add(downstreamNode);

    private void Emit(DiffPacket<TOut> packet)
    {
        foreach (var s in _subscribers) s.ReceivePacket(packet);
    }

    private sealed class RightInputReceiver : IDataflowReceiver<TRight>
    {
        private readonly JoinNode<TLeft, TRight, TKey, TOut> _parent;
        public RightInputReceiver(JoinNode<TLeft, TRight, TKey, TOut> parent) => _parent = parent;
        public void ReceivePacket(DiffPacket<TRight> packet) => _parent.ReceiveRightPacket(packet);
    }
}
