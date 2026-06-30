using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Eidolon.Core;

// ── DI entry point ─────────────────────────────────────────────────────────────

public static class EidolonServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Eidolon CDC pipeline and the <see cref="IEidolonStore"/>
    /// singleton that controllers / endpoints use to query materialized views.
    /// </summary>
    /// <example>
    /// services.AddEidolon(config, pipeline =>
    /// {
    ///     pipeline
    ///         .Stream&lt;Order&gt;("orders")
    ///         .Where(o => o.IsActive)
    ///         .Reduce(o => o.CustomerId, () => 0m,
    ///                 (sum, o, m) => sum + o.Total * m,
    ///                 (id, sum) => new CustomerBalance(id, sum),
    ///                 isEmpty: v => v == 0m)
    ///         .Materialize(b => b.CustomerId, "customer_balances");
    /// });
    /// </example>
    public static IServiceCollection AddEidolon(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<EidolonBuilder> configure)
    {
        var connectionString = configuration.GetConnectionString("Eidolon")
            ?? throw new InvalidOperationException(
                "Eidolon requires a connection string named 'Eidolon'. " +
                "Add it to appsettings.json under ConnectionStrings.Eidolon or " +
                "as the environment variable ConnectionStrings__Eidolon.");

        var store = new EidolonStore();
        services.AddSingleton<IEidolonStore>(store);

        var builder = new EidolonBuilder(connectionString, store);
        configure(builder);

        services.AddHostedService(sp =>
            new EidolonHostedService(builder.Starters, sp.GetRequiredService<ILogger<EidolonHostedService>>()));

        return services;
    }
}

// ── Fluent pipeline builder ────────────────────────────────────────────────────

public sealed class EidolonBuilder
{
    internal string ConnectionString { get; }
    internal EidolonStore Store { get; }
    internal List<Func<CancellationToken, Task>> Starters { get; } = [];

    // Dedup: one CDC connection per table, regardless of how many streams branch off it.
    private readonly Dictionary<(string table, Type type), object> _sources = new();

    internal EidolonBuilder(string connectionString, EidolonStore store)
    {
        ConnectionString = connectionString;
        Store = store;
    }

    /// <summary>
    /// Opens a CDC stream for <paramref name="tableName"/>.
    /// Calling this twice with the same table name returns the same stream —
    /// only one replication connection is opened.
    /// </summary>
    public IDataflowStream<T> Stream<T>(string tableName)
    {
        var key = (tableName, typeof(T));
        if (_sources.TryGetValue(key, out var existing))
            return (IDataflowStream<T>)existing;

        var checkpoint = new LsnCheckpoint(
            Path.Combine(AppContext.BaseDirectory, "eidolon-checkpoints"),
            $"eidolon_{tableName.Replace('.', '_')}_{typeof(T).Name}");

        var source = new PostgresCdcSource<T>(
            ConnectionString,
            tableName,
            new MemoryStateStore<string, T>(),
            checkpoint,
            // Logger is resolved lazily via a factory so we don't need ILogger<T> at builder time.
            Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);

        Starters.Add(source.StartAsync);

        var stream = new DataflowStream<T>(this, source.Subscribe);
        _sources[key] = stream;
        return stream;
    }

    internal void RegisterView<TKey, TResult>(string name, MaterializedView<TKey, TResult> view)
        where TKey : notnull => Store.Register(name, view);
}

// ── Stream interface ───────────────────────────────────────────────────────────

public interface IDataflowStream<T>
{
    EidolonBuilder Builder { get; }
    void Subscribe(IDataflowReceiver<T> receiver);
}

internal sealed class DataflowStream<T> : IDataflowStream<T>
{
    private readonly Action<IDataflowReceiver<T>> _subscribe;
    public EidolonBuilder Builder { get; }

    public DataflowStream(EidolonBuilder builder, Action<IDataflowReceiver<T>> subscribe)
    {
        Builder = builder;
        _subscribe = subscribe;
    }

    public void Subscribe(IDataflowReceiver<T> receiver) => _subscribe(receiver);
}

// ── Pipeline operators ─────────────────────────────────────────────────────────

public static class EidolonExtensions
{
    public static IDataflowStream<T> Where<T>(
        this IDataflowStream<T> stream, Func<T, bool> predicate)
    {
        var node = new FilterNode<T>(predicate);
        stream.Subscribe(node);
        return new DataflowStream<T>(stream.Builder, node.Subscribe);
    }

    public static IDataflowStream<TOut> Select<T, TOut>(
        this IDataflowStream<T> stream, Func<T, TOut> map)
    {
        var node = new MapNode<T, TOut>(map);
        stream.Subscribe(node);
        return new DataflowStream<TOut>(stream.Builder, node.Subscribe);
    }

    public static IDataflowStream<TResult> Reduce<TInput, TKey, TState, TResult>(
        this IDataflowStream<TInput> stream,
        Func<TInput, TKey> keySelector,
        Func<TState> initialState,
        Func<TState, TInput, int, TState> reduce,
        Func<TKey, TState, TResult> resultSelector,
        IStateStore<TKey, TState>? stateStore = null,
        Func<TState, bool>? isEmpty = null) where TKey : notnull
    {
        stateStore ??= new MemoryStateStore<TKey, TState>();
        var node = new ReduceNode<TInput, TKey, TState, TResult>(
            keySelector, initialState, reduce, resultSelector, stateStore, isEmpty);
        stream.Subscribe(node);
        return new DataflowStream<TResult>(stream.Builder, node.Subscribe);
    }

    public static IDataflowStream<TResult> Join<TLeft, TRight, TResult, TKey>(
        this IDataflowStream<TLeft> stream,
        string rightTableName,
        Func<TLeft, TKey> leftKeySelector,
        Func<TRight, TKey> rightKeySelector,
        Func<TLeft, TRight, TResult> resultSelector,
        IStateStore<TKey, Dictionary<TLeft, short>>? leftStore = null,
        IStateStore<TKey, Dictionary<TRight, short>>? rightStore = null)
        where TKey : notnull where TLeft : notnull where TRight : notnull
    {
        leftStore  ??= new MemoryStateStore<TKey, Dictionary<TLeft, short>>();
        rightStore ??= new MemoryStateStore<TKey, Dictionary<TRight, short>>();

        var rightStream = stream.Builder.Stream<TRight>(rightTableName);
        var join = new JoinNode<TLeft, TRight, TKey, TResult>(
            leftKeySelector, rightKeySelector, resultSelector, leftStore, rightStore);

        stream.Subscribe(join);
        rightStream.Subscribe(join.RightReceiver);
        return new DataflowStream<TResult>(stream.Builder, join.Subscribe);
    }

    public static IDataflowStream<T> SlidingWindow<T>(
        this IDataflowStream<T> stream, TimeSpan windowSize)
    {
        var node = new TimeWindowNode<T>(windowSize);
        stream.Subscribe(node);
        return new DataflowStream<T>(stream.Builder, node.Subscribe);
    }

    public static IDataflowStream<T> EventTimeWindow<T>(
        this IDataflowStream<T> stream,
        TimeSpan windowSize,
        Func<T, DateTime> timeExtractor)
    {
        var node = new EventTimeWindowNode<T>(windowSize, timeExtractor);
        stream.Subscribe(node);
        return new DataflowStream<T>(stream.Builder, node.Subscribe);
    }

    /// <summary>
    /// Terminal operator. Materializes the stream into an in-process queryable view
    /// stored under <paramref name="name"/>. No data is written to Postgres.
    /// Retrieve the view later via <c>IEidolonStore.GetView&lt;TKey,T&gt;(name)</c>.
    /// </summary>
    public static IMaterializedView<TKey, T> Materialize<T, TKey>(
        this IDataflowStream<T> stream,
        Func<T, TKey> keySelector,
        string name,
        IStateStore<TKey, T>? store = null)
        where TKey : notnull
    {
        store ??= new MemoryStateStore<TKey, T>();
        var view = new MaterializedView<TKey, T>(keySelector, store);
        stream.Subscribe(view);
        stream.Builder.RegisterView(name, view);
        return view;
    }
}

// ── Hosted service ─────────────────────────────────────────────────────────────

internal sealed class EidolonHostedService : BackgroundService
{
    private readonly List<Func<CancellationToken, Task>> _starters;
    private readonly ILogger<EidolonHostedService> _logger;

    public EidolonHostedService(
        List<Func<CancellationToken, Task>> starters,
        ILogger<EidolonHostedService> logger)
    {
        _starters = starters;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Eidolon starting {Count} CDC stream(s).", _starters.Count);
        var tasks = new List<Task>(_starters.Count);
        foreach (var start in _starters)
            tasks.Add(start(stoppingToken));

        try
        {
            await Task.WhenAll(tasks);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
        catch (Exception ex)
        {
            _logger.LogCritical(ex, "One or more Eidolon CDC streams terminated unexpectedly.");
            throw;
        }

        _logger.LogInformation("Eidolon shut down cleanly.");
    }
}
