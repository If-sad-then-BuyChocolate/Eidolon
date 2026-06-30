using System.Linq;
using Eidolon.Core;
using Xunit;

namespace Eidolon.Tests;

public class JoinTests
{
    private readonly record struct User(int Id, string Name);
    private readonly record struct Order(int OrderId, int UserId, decimal Amount);
    private readonly record struct UserOrder(string Name, decimal Amount);

    [Fact]
    public void JoinNode_ShouldJoinStreamsCorrectly()
    {
        // Arrange
        var join = new JoinNode<User, Order, int, UserOrder>(
            u => u.Id,
            o => o.UserId,
            (u, o) => new UserOrder(u.Name, o.Amount),
            new MemoryStateStore<int, Dictionary<User, short>>(),
            new MemoryStateStore<int, Dictionary<Order, short>>()
        );

        var sink = new MemorySinkNode<UserOrder>();
        join.Subscribe(sink);

        var user = new User(1, "Alice");
        var order1 = new Order(101, 1, 50.0m);
        var order2 = new Order(102, 1, 150.0m);

        // Act - Insert User
        join.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = 1, Lsn = 1 });

        // Assert
        Assert.Empty(sink.GetCurrentState());

        // Act - Insert Orders
        join.RightReceiver.ReceivePacket(new DiffPacket<Order> { Payload = order1, Multiplicity = 1, Lsn = 2 });
        join.RightReceiver.ReceivePacket(new DiffPacket<Order> { Payload = order2, Multiplicity = 1, Lsn = 3 });

        // Assert
        var state = sink.GetCurrentState().ToList();
        Assert.Equal(2, state.Count);
        Assert.Contains(new UserOrder("Alice", 50.0m), state);
        Assert.Contains(new UserOrder("Alice", 150.0m), state);

        // Act - Delete one order
        join.RightReceiver.ReceivePacket(new DiffPacket<Order> { Payload = order1, Multiplicity = -1, Lsn = 4 });

        // Assert
        state = sink.GetCurrentState().ToList();
        Assert.Single(state);
        Assert.Contains(new UserOrder("Alice", 150.0m), state);
        
        // Act - Delete User
        join.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = -1, Lsn = 5 });
        
        // Assert
        Assert.Empty(sink.GetCurrentState());
    }

    [Fact]
    public void JoinNode_OutOfOrderInsertsAndDeletes_ResolveCorrectly()
    {
        // Arrange
        var join = new JoinNode<User, Order, int, UserOrder>(
            u => u.Id,
            o => o.UserId,
            (u, o) => new UserOrder(u.Name, o.Amount),
            new MemoryStateStore<int, Dictionary<User, short>>(),
            new MemoryStateStore<int, Dictionary<Order, short>>()
        );

        var sink = new MemorySinkNode<UserOrder>();
        join.Subscribe(sink);

        var user = new User(1, "Bob");
        var order = new Order(201, 1, 100.0m);

        // Act: Out of order execution
        // 1. Delete user (-1) arrives BEFORE insert user (+1)
        join.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = -1, Lsn = 1 });
        
        // 2. Insert order (+1) arrives
        join.RightReceiver.ReceivePacket(new DiffPacket<Order> { Payload = order, Multiplicity = 1, Lsn = 2 });
        
        // Assert partial state: 
        // Order probes User, finds User at -1. Emits UserOrder at -1.
        Assert.Equal(-1, sink.GetMultiplicity(new UserOrder("Bob", 100.0m)));

        // 3. Insert user (+1) arrives
        join.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = 1, Lsn = 3 });

        // Assert final state:
        // User insert cancels the -1 in arrangement (becoming 0).
        // It also probes Order, finds Order at +1. Emits UserOrder at +1.
        // The Sink aggregates -1 + 1 = 0.
        Assert.Empty(sink.GetCurrentState());
        Assert.Equal(0, sink.GetMultiplicity(new UserOrder("Bob", 100.0m)));
    }
}
