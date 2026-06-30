using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;

namespace Eidolon.Core;

public class Arrangement<TKey, TValue> where TKey : notnull where TValue : notnull
{
    private readonly IStateStore<TKey, Dictionary<TValue, short>> _state;
    private readonly object[] _locks = new object[256];

    public Arrangement(IStateStore<TKey, Dictionary<TValue, short>> state)
    {
        _state = state;
        for (int i = 0; i < _locks.Length; i++) _locks[i] = new object();
    }

    private object GetLockObject(TKey key) => _locks[(key.GetHashCode() & 0x7FFFFFFF) % 256];

    public void Add(TKey key, TValue value, short multiplicity)
    {
        lock (GetLockObject(key))
        {
            if (!_state.TryGetValue(key, out var dict) || dict == null)
            {
                dict = new Dictionary<TValue, short>();
            }

            if (!dict.ContainsKey(value)) dict[value] = 0;
            dict[value] += multiplicity;
            if (dict[value] == 0) dict.Remove(value);

            if (dict.Count == 0)
            {
                _state.TryRemove(key, out _);
            }
            else
            {
                _state.Set(key, dict);
            }
        }
    }

    public IEnumerable<(TValue Payload, short Multiplicity)> GetValues(TKey key)
    {
        lock (GetLockObject(key))
        {
            if (_state.TryGetValue(key, out var dict) && dict != null)
            {
                var result = new List<(TValue, short)>();
                foreach (var kvp in dict)
                {
                    result.Add((kvp.Key, kvp.Value));
                }
                return result;
            }
            return [];
        }
    }
}
