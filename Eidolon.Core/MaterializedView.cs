using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace Eidolon.Core;

/// <summary>
/// A live, queryable in-process view maintained by the Eidolon pipeline.
/// Frontends and APIs read from this; Postgres is never touched for reads.
/// </summary>
public interface IMaterializedView<TKey, TResult> where TKey : notnull
{
    /// <summary>Returns the current value for the key, or default if not present.</summary>
    TResult? Get(TKey key);

    /// <summary>Returns false if the key is not present.</summary>
    bool TryGet(TKey key, out TResult? value);

    /// <summary>Snapshot of all current values. Safe to enumerate while the pipeline is running.</summary>
    IReadOnlyList<TResult> GetAll();

    /// <summary>Current number of entries in the view.</summary>
    int Count { get; }
}

/// <summary>
/// Internal implementation — receives DiffPackets from the pipeline and maintains
/// the materialized state. Registered with <see cref="IEidolonStore"/> by name.
/// </summary>
internal sealed class MaterializedView<TKey, TResult> : IMaterializedView<TKey, TResult>, IDataflowReceiver<TResult>
    where TKey : notnull
{
    private readonly Func<TResult, TKey> _keySelector;
    private readonly IStateStore<TKey, TResult> _store;
    private readonly ReaderWriterLockSlim _rwLock = new(LockRecursionPolicy.NoRecursion);

    public MaterializedView(Func<TResult, TKey> keySelector, IStateStore<TKey, TResult> store)
    {
        _keySelector = keySelector;
        _store = store;
    }

    public void ReceivePacket(DiffPacket<TResult> packet)
    {
        var key = _keySelector(packet.Payload);
        _rwLock.EnterWriteLock();
        try
        {
            if (packet.Multiplicity > 0)
                _store.Set(key, packet.Payload);
            else
                _store.TryRemove(key, out _);
        }
        finally { _rwLock.ExitWriteLock(); }
    }

    public TResult? Get(TKey key)
    {
        _rwLock.EnterReadLock();
        try { return _store.TryGetValue(key, out var v) ? v : default; }
        finally { _rwLock.ExitReadLock(); }
    }

    public bool TryGet(TKey key, out TResult? value)
    {
        _rwLock.EnterReadLock();
        try { return _store.TryGetValue(key, out value); }
        finally { _rwLock.ExitReadLock(); }
    }

    public IReadOnlyList<TResult> GetAll()
    {
        _rwLock.EnterReadLock();
        try { return _store.GetAll().Select(kv => kv.Value).ToList(); }
        finally { _rwLock.ExitReadLock(); }
    }

    public int Count
    {
        get
        {
            _rwLock.EnterReadLock();
            try { return _store.GetAll().Count(); }
            finally { _rwLock.ExitReadLock(); }
        }
    }
}
