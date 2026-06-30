using System.Collections.Concurrent;
using System.Collections.Generic;

namespace Eidolon.Core;

public class MemoryStateStore<TKey, TValue> : IStateStore<TKey, TValue> where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, TValue> _store = new();

    public bool TryGetValue(TKey key, out TValue? value)
    {
        return _store.TryGetValue(key, out value);
    }

    public void Set(TKey key, TValue value)
    {
        _store[key] = value;
    }

    public bool TryRemove(TKey key, out TValue? value)
    {
        return _store.TryRemove(key, out value);
    }

    public IEnumerable<KeyValuePair<TKey, TValue>> GetAll()
    {
        return _store;
    }
}
