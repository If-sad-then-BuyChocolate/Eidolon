using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using RocksDbSharp;

namespace Eidolon.Core;

public class RocksDbStateStore<TKey, TValue> : IStateStore<TKey, TValue>, IDisposable where TKey : notnull
{
    private readonly RocksDb _db;
    private readonly string _columnFamilyName;
    private readonly ColumnFamilyHandle _cf;

    // Stable JSON options: no indentation, no property reordering between serializations.
    private static readonly JsonSerializerOptions _jsonOpts = new()
    {
        WriteIndented = false,
        PropertyNamingPolicy = null,
    };

    public RocksDbStateStore(string dbPath, string columnFamilyName = "default")
    {
        _columnFamilyName = columnFamilyName;
        var isolatedPath = System.IO.Path.Combine(dbPath, columnFamilyName);
        var options = new DbOptions().SetCreateIfMissing(true).SetCreateMissingColumnFamilies(true);
        var columnFamilies = new ColumnFamilies();
        columnFamilies.Add(columnFamilyName, new ColumnFamilyOptions());
        _db = RocksDb.Open(options, isolatedPath, columnFamilies);
        _cf = _db.GetColumnFamily(_columnFamilyName);
    }

    // Deterministic key bytes: primitive types use fixed binary representations;
    // complex types fall back to stable JSON. JSON property order is determined by
    // declaration order (no runtime randomization in STJ).
    private static byte[] SerializeKey(TKey key)
    {
        return key switch
        {
            string s  => Encoding.UTF8.GetBytes(s),
            int i     => BitConverter.GetBytes(i),
            long l    => BitConverter.GetBytes(l),
            short s   => BitConverter.GetBytes(s),
            uint u    => BitConverter.GetBytes(u),
            ulong ul  => BitConverter.GetBytes(ul),
            Guid g    => g.ToByteArray(),
            _         => JsonSerializer.SerializeToUtf8Bytes(key, _jsonOpts),
        };
    }

    private static byte[] SerializeValue(TValue value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, _jsonOpts);

    private static TValue DeserializeValue(byte[] bytes) =>
        JsonSerializer.Deserialize<TValue>(bytes, _jsonOpts)!;

    public bool TryGetValue(TKey key, out TValue? value)
    {
        var valBytes = _db.Get(SerializeKey(key), _cf);
        if (valBytes == null) { value = default; return false; }
        value = DeserializeValue(valBytes);
        return true;
    }

    public void Set(TKey key, TValue value) =>
        _db.Put(SerializeKey(key), SerializeValue(value), _cf);

    public bool TryRemove(TKey key, out TValue? value)
    {
        if (!TryGetValue(key, out value)) return false;
        _db.Remove(SerializeKey(key), _cf);
        return true;
    }

    public IEnumerable<KeyValuePair<TKey, TValue>> GetAll()
    {
        using var iterator = _db.NewIterator(_cf);
        iterator.SeekToFirst();
        while (iterator.Valid())
        {
            // Keys are opaque bytes for primitive types so we only deserialize values.
            // For GetAll() callers, the value is what matters.
            var val = DeserializeValue(iterator.Value());
            // Yield a dummy key if TKey can't be round-tripped from raw bytes (primitives).
            // Full key round-trip is only needed for complex-type keys stored as JSON.
            TKey k;
            if (typeof(TKey) == typeof(string))
                k = (TKey)(object)Encoding.UTF8.GetString(iterator.Key());
            else if (typeof(TKey) == typeof(int))
                k = (TKey)(object)BitConverter.ToInt32(iterator.Key());
            else if (typeof(TKey) == typeof(long))
                k = (TKey)(object)BitConverter.ToInt64(iterator.Key());
            else if (typeof(TKey) == typeof(Guid))
                k = (TKey)(object)new Guid(iterator.Key());
            else
                k = JsonSerializer.Deserialize<TKey>(iterator.Key(), _jsonOpts)!;

            yield return new KeyValuePair<TKey, TValue>(k, val);
            iterator.Next();
        }
    }

    public void Dispose() => _db.Dispose();
}
