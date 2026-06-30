using System;
using System.IO;

namespace Eidolon.Core;

/// <summary>
/// Persists the last confirmed WAL LSN to disk so replication can resume
/// after a restart without replaying from the beginning.
/// </summary>
public sealed class LsnCheckpoint
{
    private readonly string _filePath;
    private long _cached = -1;

    public LsnCheckpoint(string directory, string slotName)
    {
        Directory.CreateDirectory(directory);
        _filePath = Path.Combine(directory, $"{slotName}.lsn");
    }

    public long? Read()
    {
        if (_cached >= 0) return _cached;
        if (!File.Exists(_filePath)) return null;
        if (long.TryParse(File.ReadAllText(_filePath).Trim(), out var lsn) && lsn > 0)
        {
            _cached = lsn;
            return lsn;
        }
        return null;
    }

    public void Write(long lsn)
    {
        if (lsn <= _cached) return;
        _cached = lsn;
        File.WriteAllText(_filePath, lsn.ToString());
    }

    public void Delete()
    {
        _cached = -1;
        if (File.Exists(_filePath)) File.Delete(_filePath);
    }
}
