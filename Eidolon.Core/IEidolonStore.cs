using System;
using System.Collections.Generic;

namespace Eidolon.Core;

// TODO: Auto MCP server — expose each named materialized view as an MCP tool so AI agents
// (Claude, Copilot, Cursor, etc.) can query live data natively without a custom API.
// One tool per view, auto-named from the view name (e.g. "customer_spend" → get_customer_spend).
// Key as input parameter, handler is store.GetView(...).Get(key). MCP protocol is thin JSON —
// the hard part (the data) is already done.

/// <summary>
/// Injectable registry of all materialized views.
/// Inject this into your controllers / minimal-API endpoints to query live data.
/// </summary>
public interface IEidolonStore
{
    /// <summary>
    /// Returns the named materialized view. Throws <see cref="KeyNotFoundException"/>
    /// if no view with that name was declared in the pipeline.
    /// </summary>
    IMaterializedView<TKey, TResult> GetView<TKey, TResult>(string name) where TKey : notnull;
}

/// <summary>Internal implementation registered as a singleton in DI.</summary>
internal sealed class EidolonStore : IEidolonStore
{
    private readonly Dictionary<string, object> _views = new(StringComparer.OrdinalIgnoreCase);

    internal void Register<TKey, TResult>(string name, MaterializedView<TKey, TResult> view)
        where TKey : notnull
    {
        if (_views.ContainsKey(name))
            throw new InvalidOperationException(
                $"A materialized view named '{name}' has already been registered.");
        _views[name] = view;
    }

    public IMaterializedView<TKey, TResult> GetView<TKey, TResult>(string name) where TKey : notnull
    {
        if (_views.TryGetValue(name, out var obj) && obj is IMaterializedView<TKey, TResult> view)
            return view;

        if (_views.ContainsKey(name))
            throw new InvalidCastException(
                $"View '{name}' exists but was registered with different type parameters.");

        throw new KeyNotFoundException(
            $"No materialized view named '{name}' was registered. " +
            $"Declare it in AddEidolon(...) with .Materialize(\"{name}\").");
    }
}
