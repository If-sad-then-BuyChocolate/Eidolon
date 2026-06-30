using System.Linq;
using Eidolon.Core;
using Xunit;

namespace Eidolon.Tests;

public class ReduceTests
{
    private readonly record struct Order(int OrderId, string Category, decimal Amount);
    private readonly record struct CategorySummary(string Category, decimal TotalAmount, int OrderCount);

    [Fact]
    public void ReduceNode_ComputesSumCorrectly_WithRetractions()
    {
        // Arrange
        // Group by Category, maintain a state of (TotalAmount, OrderCount), output CategorySummary
        var reduceNode = new ReduceNode<Order, string, (decimal Total, int Count), CategorySummary>(
            keySelector: o => o.Category,
            initialState: () => (0m, 0),
            reduceFunc: (state, order, multiplicity) => 
            {
                return (state.Total + (order.Amount * multiplicity), state.Count + multiplicity);
            },
            outputSelector: (key, state) => new CategorySummary(key, state.Total, state.Count),
            stateStore: new MemoryStateStore<string, (decimal Total, int Count)>()
        );

        var sink = new MemorySinkNode<CategorySummary>();
        reduceNode.Subscribe(sink);

        var o1 = new Order(1, "Electronics", 100.0m);
        var o2 = new Order(2, "Electronics", 50.0m);
        var o3 = new Order(3, "Books", 20.0m);

        // Act - Insert 3 orders
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o1, Multiplicity = 1, Lsn = 1 });
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o2, Multiplicity = 1, Lsn = 2 });
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o3, Multiplicity = 1, Lsn = 3 });

        // Assert - Current state
        var state = sink.GetCurrentState().ToList();
        Assert.Equal(2, state.Count);
        Assert.Contains(new CategorySummary("Electronics", 150.0m, 2), state);
        Assert.Contains(new CategorySummary("Books", 20.0m, 1), state);

        // Act - Update order 1 from 100 to 120
        // An update is a -1 of the old and a +1 of the new
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o1, Multiplicity = -1, Lsn = 4 });
        var o1_updated = o1 with { Amount = 120.0m };
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o1_updated, Multiplicity = 1, Lsn = 5 });

        // Assert - Updated state
        state = sink.GetCurrentState().ToList();
        Assert.Contains(new CategorySummary("Electronics", 170.0m, 2), state); // 150 - 100 + 120 = 170

        // Act - Delete Book
        reduceNode.ReceivePacket(new DiffPacket<Order> { Payload = o3, Multiplicity = -1, Lsn = 6 });
        
        // Assert
        state = sink.GetCurrentState().ToList();
        Assert.Single(state); // Only electronics left!
        Assert.DoesNotContain(new CategorySummary("Books", 20.0m, 1), state);
        
        // Verify book multiplicity is 0
        Assert.Equal(0, sink.GetMultiplicity(new CategorySummary("Books", 20.0m, 1)));
        Assert.Equal(0, sink.GetMultiplicity(new CategorySummary("Books", 0.0m, 0))); // Wait, state goes to 0,0 but sink aggregations collapse to 0 
    }
}
