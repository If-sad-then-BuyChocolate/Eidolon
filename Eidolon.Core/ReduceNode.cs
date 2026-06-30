using System;

namespace Eidolon.Core;

public class ReduceNode<TInput, TKey, TState, TOutput> : IDataflowReceiver<TInput>, IDataflowNode<TInput, TOutput> where TKey : notnull
{
    private readonly Func<TInput, TKey> _keySelector;
    private readonly Func<TState> _initialState;
    private readonly Func<TState, TInput, int, TState> _reduceFunc;
    private readonly Func<TKey, TState, TOutput> _outputSelector;
    
    private readonly Func<TState, bool>? _isEmpty;
    private readonly IStateStore<TKey, TState> _stateStore;
    
    private IDataflowReceiver<TOutput>? _subscriber;

    public ReduceNode(
        Func<TInput, TKey> keySelector,
        Func<TState> initialState,
        Func<TState, TInput, int, TState> reduceFunc,
        Func<TKey, TState, TOutput> outputSelector,
        IStateStore<TKey, TState> stateStore,
        Func<TState, bool>? isEmpty = null)
    {
        _keySelector = keySelector;
        _initialState = initialState;
        _reduceFunc = reduceFunc;
        _outputSelector = outputSelector;
        _stateStore = stateStore;
        _isEmpty = isEmpty;
    }

    public void Subscribe(IDataflowReceiver<TOutput> downstreamNode)
    {
        _subscriber = downstreamNode;
    }

    public void ReceivePacket(DiffPacket<TInput> packet)
    {
        if (_subscriber == null) return;

        var key = _keySelector(packet.Payload);

        // Lock on the key hash to ensure atomic state transitions
        lock (GetLockObject(key))
        {
            var exists = _stateStore.TryGetValue(key, out var oldState);
            var stateToUpdate = exists ? oldState! : _initialState();

            // 1. If a previous state existed, retract it downstream (-1)
            if (exists)
            {
                _subscriber.ReceivePacket(new DiffPacket<TOutput>
                {
                    Payload = _outputSelector(key, oldState!),
                    Multiplicity = -1,
                    Lsn = packet.Lsn
                });
            }

            // 2. Compute the new state
            var newState = _reduceFunc(stateToUpdate, packet.Payload, packet.Multiplicity);

            bool stateIsEmpty = _isEmpty != null ? _isEmpty(newState) : System.Collections.Generic.EqualityComparer<TState>.Default.Equals(newState, default);

            if (stateIsEmpty)
            {
                // The group has completely emptied out. Remove from RocksDB!
                _stateStore.TryRemove(key, out _);
            }
            else
            {
                _stateStore.Set(key, newState);
                
                // 4. Emit the new state downstream (+1)
                _subscriber.ReceivePacket(new DiffPacket<TOutput>
                {
                    Payload = _outputSelector(key, newState),
                    Multiplicity = 1,
                    Lsn = packet.Lsn
                });
            }
        }
    }

    // A simple lock striping mechanism to avoid locking the entire dictionary
    private readonly object[] _locks = InitLocks();
    private static object[] InitLocks()
    {
        var locks = new object[256];
        for (int i = 0; i < locks.Length; i++) locks[i] = new object();
        return locks;
    }
    private object GetLockObject(TKey key)
    {
        return _locks[(key.GetHashCode() & 0x7FFFFFFF) % _locks.Length];
    }
}
