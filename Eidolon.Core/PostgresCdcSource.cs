using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using Npgsql.Replication.PgOutput.Messages;
using NpgsqlTypes;

namespace Eidolon.Core;

/// <summary>
/// Read-only CDC source that tails a Postgres table's WAL stream.
/// Never modifies, creates, alters, or deletes any user table.
/// The only Postgres objects it manages are:
///   • one publication per table  (system catalog — not a user table)
///   • one replication slot       (system catalog — not a user table)
/// Both are created only if they don't already exist.
/// </summary>
public sealed class PostgresCdcSource<T>
{
    private readonly string _connectionString;
    private readonly string _schema;
    private readonly string _table;
    private readonly string _slotName;
    private readonly string _publicationName;
    private readonly List<IDataflowReceiver<T>> _subscribers = [];
    private readonly IStateStore<string, T> _stateCache;
    private readonly PropertyInfo _pkProperty;
    private readonly Dictionary<string, PropertyInfo> _propertyMap;
    private readonly LsnCheckpoint _checkpoint;
    private readonly ILogger _logger;

    public PostgresCdcSource(
        string connectionString,
        string tableName,
        IStateStore<string, T> stateCache,
        LsnCheckpoint checkpoint,
        ILogger logger)
    {
        _connectionString = connectionString;
        (_schema, _table) = ParseTableName(tableName);
        _slotName = SanitizeName($"eidolon_{_schema}_{_table}");
        _publicationName = SanitizeName($"eidolon_pub_{_schema}_{_table}");
        _stateCache = stateCache;
        _checkpoint = checkpoint;
        _logger = logger;

        _pkProperty = ResolvePrimaryKey();

        _propertyMap = typeof(T)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .ToDictionary(p => p.Name.ToLowerInvariant(), p => p);
    }

    public void Subscribe(IDataflowReceiver<T> node) => _subscribers.Add(node);

    // ── Public entry point ─────────────────────────────────────────────────────

    public async Task StartAsync(CancellationToken ct)
    {
        await InitialSetupAsync(ct);

        var delay = TimeSpan.FromSeconds(1);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await StreamWalAsync(ct);
                return; // clean shutdown via cancellation
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "WAL stream for {Schema}.{Table} failed. Reconnecting in {Delay}s.",
                    _schema, _table, delay.TotalSeconds);
                try { await Task.Delay(delay, ct); } catch (OperationCanceledException) { return; }
                delay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 60));
            }
        }
    }

    // ── Setup: publication + slot + initial snapshot ───────────────────────────

    private async Task InitialSetupAsync(CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        await EnsurePublicationAsync(conn, ct);

        string? snapshotName = null;
        try
        {
            snapshotName = await CreatePersistentSlotAsync(conn, ct);
            _logger.LogInformation("Created replication slot '{Slot}'.", _slotName);
        }
        catch (PostgresException ex) when (ex.SqlState == "42710")
        {
            _logger.LogInformation(
                "Replication slot '{Slot}' already exists — resuming from LSN checkpoint.", _slotName);
        }

        if (snapshotName != null)
            await TakeSnapshotAsync(snapshotName, ct);
    }

    private async Task EnsurePublicationAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        // Parameterised check — never interpolate user data into SQL.
        await using var check = new NpgsqlCommand(
            "SELECT COUNT(1) FROM pg_publication WHERE pubname = @n", conn);
        check.Parameters.AddWithValue("@n", _publicationName);
        var exists = (long)(await check.ExecuteScalarAsync(ct))! > 0;

        if (!exists)
        {
            // Identifiers are sanitised by SanitizeName() and quoted by Q().
            await using var create = new NpgsqlCommand(
                $"CREATE PUBLICATION {Q(_publicationName)} FOR TABLE {Q(_schema)}.{Q(_table)}", conn);
            await create.ExecuteNonQueryAsync(ct);
            _logger.LogInformation("Created publication '{Pub}'.", _publicationName);
        }
    }

    private async Task<string> CreatePersistentSlotAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        // 'false' = persistent slot so it survives reconnects and process restarts.
        await using var cmd = new NpgsqlCommand(
            $"SELECT snapshot_name FROM pg_create_logical_replication_slot({Param(_slotName)}, 'pgoutput', false)",
            conn);
        cmd.Parameters.AddWithValue(Param(_slotName).TrimStart('@'), _slotName);
        var result = await cmd.ExecuteScalarAsync(ct);
        return result is string s ? s : string.Empty;
    }

    private async Task TakeSnapshotAsync(string snapshotName, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(
            System.Data.IsolationLevel.RepeatableRead, ct);

        if (!string.IsNullOrEmpty(snapshotName))
        {
            // SET TRANSACTION SNAPSHOT is safe: snapshotName comes from Postgres itself.
            await using var snap = new NpgsqlCommand(
                $"SET TRANSACTION SNAPSHOT '{EscapeLiteral(snapshotName)}'", conn, tx);
            await snap.ExecuteNonQueryAsync(ct);
        }

        await using var sel = new NpgsqlCommand(
            $"SELECT * FROM {Q(_schema)}.{Q(_table)}", conn, tx);
        await using var reader = await sel.ExecuteReaderAsync(ct);

        int count = 0;
        while (await reader.ReadAsync(ct))
        {
            var payload = MapFromReader(reader);
            var key = GetKey(payload);
            _stateCache.Set(key, payload);
            Emit(new DiffPacket<T> { Payload = payload, Multiplicity = 1, Lsn = 0 });
            count++;
        }

        await tx.CommitAsync(ct);
        _logger.LogInformation("Snapshot complete — {Count} rows loaded from {Schema}.{Table}.",
            count, _schema, _table);
    }

    // ── WAL streaming ──────────────────────────────────────────────────────────

    private async Task StreamWalAsync(CancellationToken ct)
    {
        await using var conn = new LogicalReplicationConnection(_connectionString);
        await conn.Open(ct);

        var slot = new PgOutputReplicationSlot(_slotName);
        var options = new PgOutputReplicationOptions(_publicationName, protocolVersion: 1);

        // Resume from last durable checkpoint, or let Postgres decide the start point.
        NpgsqlLogSequenceNumber? startLsn = null;
        var saved = _checkpoint.Read();
        if (saved.HasValue)
            startLsn = new NpgsqlLogSequenceNumber((ulong)saved.Value);

        var stream = startLsn.HasValue
            ? conn.StartReplication(slot, options, ct, startLsn.Value)
            : conn.StartReplication(slot, options, ct);

        _logger.LogInformation(
            "WAL streaming started for {Schema}.{Table} from LSN {Lsn}.",
            _schema, _table, startLsn?.ToString() ?? "slot default");

        await foreach (var message in stream.WithCancellation(ct))
        {
            await HandleMessageAsync(message, ct);

            // Acknowledge to Postgres so WAL can be reclaimed.
            conn.SetReplicationStatus(message.WalEnd);

            // Durably persist our position so restarts don't replay old data.
            _checkpoint.Write((long)(ulong)message.WalEnd);
        }
    }

    private async Task HandleMessageAsync(PgOutputReplicationMessage message, CancellationToken ct)
    {
        if (message is InsertMessage insert)
        {
            var payload = await MapTupleAsync(insert.NewRow, insert.Relation.Columns, ct);
            var key = GetKey(payload);
            _stateCache.Set(key, payload);
            Emit(new DiffPacket<T>
            {
                Payload = payload,
                Multiplicity = 1,
                Lsn = (long)(ulong)insert.WalStart,
            });
        }
        else if (message is UpdateMessage update)
        {
            var newPayload = await MapTupleAsync(update.NewRow, update.Relation.Columns, ct);
            var key = GetKey(newPayload);

            if (_stateCache.TryGetValue(key, out var oldPayload))
                Emit(new DiffPacket<T>
                {
                    Payload = oldPayload!,
                    Multiplicity = -1,
                    Lsn = (long)(ulong)update.WalStart,
                });

            _stateCache.Set(key, newPayload);
            Emit(new DiffPacket<T>
            {
                Payload = newPayload,
                Multiplicity = 1,
                Lsn = (long)(ulong)update.WalStart,
            });
        }
        else if (message is KeyDeleteMessage keyDelete)
        {
            // WAL only sends PK columns for DELETE (no REPLICA IDENTITY FULL needed).
            // Read the PK value from the sparse key tuple.
            var pkValue = await ReadPkFromKeyTupleAsync(keyDelete.Key, keyDelete.Relation.Columns, ct);
            if (pkValue != null && _stateCache.TryRemove(pkValue, out var oldPayload))
            {
                Emit(new DiffPacket<T>
                {
                    Payload = oldPayload!,
                    Multiplicity = -1,
                    Lsn = (long)(ulong)keyDelete.WalStart,
                });
            }
        }
        else if (message is FullDeleteMessage fullDelete)
        {
            var payload = await MapTupleAsync(fullDelete.OldRow, fullDelete.Relation.Columns, ct);
            var key = GetKey(payload);
            _stateCache.TryRemove(key, out _);
            Emit(new DiffPacket<T>
            {
                Payload = payload,
                Multiplicity = -1,
                Lsn = (long)(ulong)fullDelete.WalStart,
            });
        }
    }

    // ── Row mapping ────────────────────────────────────────────────────────────

    private T MapFromReader(NpgsqlDataReader reader)
    {
        var obj = Activator.CreateInstance<T>()!;
        for (int i = 0; i < reader.FieldCount; i++)
        {
            var name = reader.GetName(i).ToLowerInvariant();
            if (!_propertyMap.TryGetValue(name, out var prop)) continue;
            if (reader.IsDBNull(i)) continue;
            prop.SetValue(obj, ConvertValue(reader.GetValue(i), prop.PropertyType));
        }
        return obj;
    }

    private async Task<T> MapTupleAsync(
        ReplicationTuple tuple,
        IReadOnlyList<RelationMessage.Column> columns,
        CancellationToken ct)
    {
        var obj = Activator.CreateInstance<T>()!;
        int i = 0;
        await foreach (var value in tuple.WithCancellation(ct))
        {
            if (i < columns.Count)
            {
                var colName = columns[i].ColumnName.ToLowerInvariant();
                if (_propertyMap.TryGetValue(colName, out var prop) && !value.IsDBNull)
                    prop.SetValue(obj, await ReadValueAsync(value, prop.PropertyType));
            }
            i++;
        }
        return obj;
    }

    private async Task<string?> ReadPkFromKeyTupleAsync(
        ReplicationTuple keyTuple,
        IReadOnlyList<RelationMessage.Column> columns,
        CancellationToken ct)
    {
        // Key tuple contains only REPLICA IDENTITY columns (PK by default).
        // Find the column whose name matches the PK property.
        var pkName = _pkProperty.Name.ToLowerInvariant();
        int i = 0;
        await foreach (var value in keyTuple.WithCancellation(ct))
        {
            if (i < columns.Count && columns[i].ColumnName.ToLowerInvariant() == pkName)
            {
                if (value.IsDBNull) return null;
                return (await ReadValueAsync(value, _pkProperty.PropertyType))?.ToString();
            }
            i++;
        }
        return null;
    }

    private static async Task<object?> ReadValueAsync(ReplicationValue value, Type targetType)
    {
        var t = Nullable.GetUnderlyingType(targetType) ?? targetType;

        if (t == typeof(string))          return await value.Get<string>();
        if (t == typeof(int))             return await value.Get<int>();
        if (t == typeof(long))            return await value.Get<long>();
        if (t == typeof(short))           return await value.Get<short>();
        if (t == typeof(double))          return await value.Get<double>();
        if (t == typeof(float))           return await value.Get<float>();
        if (t == typeof(decimal))         return await value.Get<decimal>();
        if (t == typeof(bool))            return await value.Get<bool>();
        if (t == typeof(Guid))            return await value.Get<Guid>();
        if (t == typeof(DateTime))        return await value.Get<DateTime>();
        if (t == typeof(DateTimeOffset))  return await value.Get<DateTimeOffset>();
        if (t == typeof(byte[]))          return await value.Get<byte[]>();

        // Fallback: read as string and convert.
        var raw = await value.Get<string>();
        try { return Convert.ChangeType(raw, t); } catch { return null; }
    }

    private static object? ConvertValue(object raw, Type targetType)
    {
        if (raw == DBNull.Value) return null;
        var t = Nullable.GetUnderlyingType(targetType) ?? targetType;
        if (t.IsAssignableFrom(raw.GetType())) return raw;
        try { return Convert.ChangeType(raw, t); } catch { return null; }
    }

    // ── Helpers ────────────────────────────────────────────────────────────────

    private string GetKey(T item) =>
        _pkProperty.GetValue(item)?.ToString()
        ?? throw new InvalidOperationException(
            $"Primary key on {typeof(T).Name} returned null — cannot index row.");

    private void Emit(DiffPacket<T> packet)
    {
        foreach (var s in _subscribers) s.ReceivePacket(packet);
    }

    private static PropertyInfo ResolvePrimaryKey()
    {
        var type = typeof(T);

        // 1. Explicit attribute wins.
        var byAttr = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.GetCustomAttribute<PrimaryKeyAttribute>() != null)
            .ToList();
        if (byAttr.Count == 1) return byAttr[0];
        if (byAttr.Count > 1)
            throw new InvalidOperationException(
                $"{type.Name} has multiple [PrimaryKey] attributes. Only one is allowed.");

        // 2. Exact name 'Id' (case-insensitive).
        var byId = type.GetProperty("Id",
            BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
        if (byId != null) return byId;

        // 3. Exactly one property ending in 'Id' — ambiguity throws.
        var byConvention = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.Name.EndsWith("Id", StringComparison.OrdinalIgnoreCase))
            .ToList();
        if (byConvention.Count == 1) return byConvention[0];
        if (byConvention.Count > 1)
            throw new InvalidOperationException(
                $"{type.Name} has multiple Id-like properties ({string.Join(", ", byConvention.Select(p => p.Name))}). " +
                $"Mark the primary key with [PrimaryKey].");

        throw new InvalidOperationException(
            $"Could not determine the primary key for {type.Name}. " +
            $"Add [PrimaryKey] to the appropriate property.");
    }

    private static (string schema, string table) ParseTableName(string name)
    {
        var parts = name.Split('.', 2);
        return parts.Length == 2 ? (parts[0].Trim(), parts[1].Trim()) : ("public", name.Trim());
    }

    // Postgres identifiers: only lowercase letters, digits, underscores; max 63 chars.
    private static string SanitizeName(string name) =>
        Regex.Replace(name.ToLowerInvariant(), @"[^a-z0-9_]", "_")[..Math.Min(name.Length, 63)];

    // Double-quote a Postgres identifier and escape interior double-quotes.
    private static string Q(string identifier) =>
        "\"" + identifier.Replace("\"", "\"\"") + "\"";

    // Escape a string literal value (for SET TRANSACTION SNAPSHOT where parameterisation isn't available).
    private static string EscapeLiteral(string value) => value.Replace("'", "''");

    // Named parameter placeholder.
    private static string Param(string name) => "@" + name.Replace(".", "_");
}
