using System.Collections.Generic;
using Eidolon.Core;

namespace Eidolon.Tests;

public class MemorySinkNode<T> : IDataflowReceiver<T> where T : notnull
{
    // A test sink that aggregates multiplicities
    private readonly Dictionary<T, short> _state = new();

    public void ReceivePacket(DiffPacket<T> packet)
    {
        if (!_state.ContainsKey(packet.Payload))
        {
            _state[packet.Payload] = 0;
        }

        _state[packet.Payload] += packet.Multiplicity;

        if (_state[packet.Payload] == 0)
        {
            _state.Remove(packet.Payload);
        }
    }

    public IEnumerable<T> GetCurrentState() => _state.Keys;
    public short GetMultiplicity(T item) => _state.TryGetValue(item, out var mult) ? mult : (short)0;
}
