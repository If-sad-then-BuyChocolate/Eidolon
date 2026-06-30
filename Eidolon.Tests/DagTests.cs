using System.Linq;
using Eidolon.Core;
using Xunit;

namespace Eidolon.Tests;

public class DagTests
{
    private readonly record struct User(int Id, string Name, int Age);

    [Fact]
    public void FilterNode_ShouldForwardInsertsAndDeletes_IfPredicateMatches()
    {
        // Arrange
        var filter = new FilterNode<User>(u => u.Age >= 18);
        var sink = new MemorySinkNode<User>();
        filter.Subscribe(sink);

        var adult = new User(1, "Alice", 25);
        var minor = new User(2, "Bob", 16);

        // Act
        // 1. Insert minor (should be dropped)
        filter.ReceivePacket(new DiffPacket<User> { Payload = minor, Multiplicity = 1, Lsn = 1 });
        
        // 2. Insert adult (should be processed)
        filter.ReceivePacket(new DiffPacket<User> { Payload = adult, Multiplicity = 1, Lsn = 2 });

        // Assert
        var state = sink.GetCurrentState().ToList();
        Assert.Single(state);
        Assert.Equal(adult, state[0]);
        Assert.Equal(1, sink.GetMultiplicity(adult));
        Assert.Equal(0, sink.GetMultiplicity(minor));

        // Act 3. Delete adult
        filter.ReceivePacket(new DiffPacket<User> { Payload = adult, Multiplicity = -1, Lsn = 3 });

        // Assert
        Assert.Empty(sink.GetCurrentState());
        Assert.Equal(0, sink.GetMultiplicity(adult));
    }

    [Fact]
    public void MapNode_ShouldMapPayloadsAndPreserveMultiplicity()
    {
        // Arrange
        var map = new MapNode<User, string>(u => u.Name);
        var sink = new MemorySinkNode<string>();
        map.Subscribe(sink);

        var user = new User(1, "Alice", 25);

        // Act - Insert
        map.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = 1, Lsn = 1 });

        // Assert
        Assert.Single(sink.GetCurrentState());
        Assert.Equal(1, sink.GetMultiplicity("Alice"));

        // Act - Delete
        map.ReceivePacket(new DiffPacket<User> { Payload = user, Multiplicity = -1, Lsn = 2 });

        // Assert
        Assert.Empty(sink.GetCurrentState());
        Assert.Equal(0, sink.GetMultiplicity("Alice"));
    }

    [Fact]
    public void Dag_ChainedMapAndFilter_WorksCorrectly()
    {
        // Arrange
        var filter = new FilterNode<User>(u => u.Age >= 18);
        var map = new MapNode<User, string>(u => u.Name);
        var sink = new MemorySinkNode<string>();

        filter.Subscribe(map);
        map.Subscribe(sink);

        var u1 = new User(1, "Alice", 25);
        var u2 = new User(2, "Bob", 16);
        var u3 = new User(3, "Charlie", 30);

        // Act - Insertions
        filter.ReceivePacket(new DiffPacket<User> { Payload = u1, Multiplicity = 1, Lsn = 1 });
        filter.ReceivePacket(new DiffPacket<User> { Payload = u2, Multiplicity = 1, Lsn = 2 });
        filter.ReceivePacket(new DiffPacket<User> { Payload = u3, Multiplicity = 1, Lsn = 3 });

        // Assert
        var state = sink.GetCurrentState().ToHashSet();
        Assert.Equal(2, state.Count);
        Assert.Contains("Alice", state);
        Assert.Contains("Charlie", state);

        // Act - Update Alice (age drops below 18, so an update would mean delete old, insert new)
        // Wait, CDC update emits -1 for old row, +1 for new row
        filter.ReceivePacket(new DiffPacket<User> { Payload = u1, Multiplicity = -1, Lsn = 4 });
        var u1New = u1 with { Age = 17 };
        filter.ReceivePacket(new DiffPacket<User> { Payload = u1New, Multiplicity = 1, Lsn = 5 });

        // Assert
        state = sink.GetCurrentState().ToHashSet();
        Assert.Single(state);
        Assert.Contains("Charlie", state);
        Assert.DoesNotContain("Alice", state);
    }
}
