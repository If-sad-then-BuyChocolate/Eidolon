using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Eidolon.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureAppConfiguration(cfg => cfg
        .AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Eidolon"] =
                "Host=localhost;Port=5432;Database=eidolon_test;Username=eidolon;Password=eidolon;",
        }))
    .ConfigureLogging(log => log
        .SetMinimumLevel(LogLevel.Information)
        .AddConsole())
    .ConfigureServices((ctx, services) =>
    {
        services.AddEidolon(ctx.Configuration, pipeline =>
        {
            // View 1: total spend per customer (completed orders only)
            pipeline
                .Stream<Order>("orders")
                .Where(o => o.Status == "completed")
                .Reduce(
                    keySelector:    o => o.CustomerId.ToString(),
                    initialState:   () => (Total: 0m, Count: 0),
                    reduce:         (state, order, mult) =>
                                        (state.Total + order.Amount * mult,
                                         state.Count + mult),
                    resultSelector: (id, state) =>
                                        new CustomerSpend(id, state.Total, state.Count),
                    isEmpty:        s => s.Count == 0)
                .Materialize(cs => cs.CustomerId, "customer_spend");

            // View 2: live pending orders
            pipeline
                .Stream<Order>("orders")
                .Where(o => o.Status == "pending")
                .Select(o => new ActiveOrder(o.OrderId, o.Product, o.Amount))
                .Materialize(ao => ao.OrderId, "pending_orders");

            // View 3: premium customers
            pipeline
                .Stream<Customer>("customers")
                .Where(c => c.Tier == "premium")
                .Materialize(c => c.CustomerId, "premium_customers");
        });

        services.AddHostedService<QueryPrinter>();
    })
    .Build();

await host.RunAsync();

// ── Models ─────────────────────────────────────────────────────────────────────

record Order(
    [property: PrimaryKey] int OrderId,
    int CustomerId,
    string Product,
    decimal Amount,
    string Status);

record Customer(
    [property: PrimaryKey] int CustomerId,
    string Name,
    string Email,
    string Tier);

record CustomerSpend(string CustomerId, decimal TotalSpent, int OrderCount);
record ActiveOrder(int OrderId, string Product, decimal Amount);

// ── Live query printer ─────────────────────────────────────────────────────────

sealed class QueryPrinter : BackgroundService
{
    private readonly IEidolonStore _store;

    public QueryPrinter(IEidolonStore store) => _store = store;

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await Task.Delay(TimeSpan.FromSeconds(3), ct);

        var spend   = _store.GetView<string, CustomerSpend>("customer_spend");
        var pending = _store.GetView<int,    ActiveOrder>  ("pending_orders");
        var premium = _store.GetView<int,    Customer>     ("premium_customers");

        Console.WriteLine();
        Console.WriteLine("╔══════════════════════════════════════════════╗");
        Console.WriteLine("║    Eidolon — live materialized views          ║");
        Console.WriteLine("╚══════════════════════════════════════════════╝");
        Console.WriteLine("Run mutations.sql in psql to see live updates.\n");

        int tick = 0;
        while (!ct.IsCancellationRequested)
        {
            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"\n── Tick #{++tick}  {DateTime.Now:HH:mm:ss} ─────────────────────────");
            Console.ResetColor();

            Console.WriteLine("\n  [customer_spend] completed order totals:");
            var spends = spend.GetAll().OrderByDescending(s => s.TotalSpent).ToList();
            if (spends.Count == 0) Console.WriteLine("    (empty)");
            foreach (var s in spends)
                Console.WriteLine($"    Customer {s.CustomerId,-4}  ${s.TotalSpent,8:F2}  ({s.OrderCount} orders)");

            Console.WriteLine("\n  [pending_orders] open orders:");
            var opens = pending.GetAll().OrderBy(o => o.OrderId).ToList();
            if (opens.Count == 0) Console.WriteLine("    (empty)");
            foreach (var o in opens)
                Console.WriteLine($"    Order {o.OrderId}  {o.Product,-15}  ${o.Amount:F2}");

            Console.WriteLine("\n  [premium_customers] premium tier:");
            var prems = premium.GetAll().OrderBy(c => c.CustomerId).ToList();
            if (prems.Count == 0) Console.WriteLine("    (empty)");
            foreach (var c in prems)
                Console.WriteLine($"    [{c.CustomerId}] {c.Name}  <{c.Email}>");

            await Task.Delay(TimeSpan.FromSeconds(4), ct);
        }
    }
}
