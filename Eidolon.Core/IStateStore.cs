using System.Collections.Generic;

namespace Eidolon.Core;

public interface IStateStore<TKey, TValue> where TKey : notnull
{
    bool TryGetValue(TKey key, out TValue? value);
    void Set(TKey key, TValue value);
    bool TryRemove(TKey key, out TValue? value);
    IEnumerable<KeyValuePair<TKey, TValue>> GetAll();
}
