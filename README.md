# Eidolon

**Live materialized views for Postgres — in your .NET app, with zero infrastructure.**

Your frontend calls an endpoint and gets data instantly. No query runs. No joins execute. No database is hit. Eidolon tails your Postgres WAL, keeps the results pre-computed in memory, and your endpoints become dictionary lookups.

```csharp
services.AddEidolon(config, pipeline =>
{
    pipeline
        .Stream<Order>("orders")
        .Where(o => o.Status == "completed")
        .Reduce(
            keySelector:    o => o.CustomerId,
            initialState:   () => 0m,
            reduce:         (total, order, mult) => total + order.Amount * mult,
            resultSelector: (id, total) => new CustomerSpend(id, total),
            isEmpty:        v => v == 0m)
        .Materialize(cs => cs.CustomerId, "customer_spend");
});

// In your endpoint — sub-millisecond, no query
app.MapGet("/spend/{id}", (string id, IEidolonStore store) =>
    store.GetView<string, CustomerSpend>("customer_spend").Get(id));
```

---

## How it works

Eidolon connects to your Postgres database as a **read-only logical replication client**. It never writes to, alters, creates, or deletes any of your tables. The only objects it manages are a replication slot and a publication — both system catalog entries, not user data.

On startup it takes a consistent snapshot of your table, then streams every INSERT, UPDATE, and DELETE in real time via the WAL. A differential dataflow pipeline transforms the changes incrementally and maintains the results in-process. Your endpoints query that in-process state directly.

```
Postgres WAL (read-only)
    ↓
Eidolon CDC source
    ↓
.Where() .Select() .Reduce() .Join()   ← in-process, incremental
    ↓
MaterializedView<TKey, TResult>        ← in-memory dictionary
    ↓
IEidolonStore.GetView(...)             ← your endpoint, sub-millisecond
```

---

## Installation

```
dotnet add package Eidolon.Core
```

**Postgres requirements:**
- Postgres 14 or later
- The database user must have the `REPLICATION` role
- The database user must own (or have been granted) the tables you want to stream
- `wal_level = logical` must be set on the Postgres server

```sql
-- Grant replication to your app user
ALTER USER your_app_user REPLICATION;
```

---

## Getting started

**1. Add the connection string**

```json
{
  "ConnectionStrings": {
    "Eidolon": "Host=...;Database=...;Username=...;Password=...;"
  }
}
```

**2. Define your models**

```csharp
// Mark the primary key — required if the property isn't named "Id"
record Order(
    [property: PrimaryKey] int OrderId,
    string CustomerId,
    decimal Amount,
    string Status);
```

**3. Wire up the pipeline**

```csharp
// Program.cs
builder.Services.AddEidolon(config, pipeline =>
{
    pipeline
        .Stream<Order>("orders")
        .Where(o => o.Status == "active")
        .Reduce(
            keySelector:    o => o.CustomerId,
            initialState:   () => (Total: 0m, Count: 0),
            reduce:         (s, o, mult) => (s.Total + o.Amount * mult, s.Count + mult),
            resultSelector: (id, s) => new Summary(id, s.Total, s.Count),
            isEmpty:        s => s.Count == 0)
        .Materialize(s => s.CustomerId, "active_order_summaries");
});
```

**4. Query it**

```csharp
app.MapGet("/summary/{customerId}", (string customerId, IEidolonStore store) =>
    store.GetView<string, Summary>("active_order_summaries").Get(customerId));
```

That's it. The view stays current for the lifetime of your application.

---

## Operators

| Operator | Description |
|----------|-------------|
| `.Stream<T>(tableName)` | Opens a CDC stream for a Postgres table |
| `.Where(predicate)` | Filters rows — retractions propagate correctly |
| `.Select(mapFunc)` | Projects to a new shape |
| `.Reduce(...)` | Incremental group-by aggregation with retraction support |
| `.Join(...)` | Incremental equi-join across two tables |
| `.SlidingWindow(duration)` | Processing-time window — items retract after the duration |
| `.EventTimeWindow(duration, timeExtractor)` | Event-time window driven by a timestamp field |
| `.Materialize(keySelector, name)` | Terminal — writes results to a named queryable view |

---

## Persistent state with RocksDB

By default views are in-memory. For large datasets that survive restarts, pass a RocksDB store:

```csharp
.Materialize(
    cs => cs.CustomerId,
    "customer_spend",
    store: new RocksDbStateStore<string, CustomerSpend>("./eidolon-data", "customer_spend"))
```

---

## Querying views

Inject `IEidolonStore` anywhere in your application:

```csharp
var view = store.GetView<string, CustomerSpend>("customer_spend");

view.Get("customer-123");       // single lookup, returns null if not found
view.TryGet("customer-123", out var result);
view.GetAll();                  // snapshot of all current entries
view.Count;                     // current entry count
```

---

## Local development

```bash
# Start Postgres with logical replication enabled
docker compose up -d

# Run the example app
cd Eidolon.TestApp
dotnet run
```

See [`docker/mutations.sql`](docker/mutations.sql) for live mutation examples to run against the test database.

---

## Roadmap

- [ ] Auto MCP server, spins up mcp endpoints for agents to use natively
- [ ] Distributed state backend (Redis) for horizontally scaled deployments
- [ ] Schema migration / column add/drop handling
- [ ] Metrics and health check endpoints
- [ ] Source generator for automatic property-to-column mapping
- [ ] Multi-tenant replication slot management

---

## License

MIT — use it in anything, no conditions.
