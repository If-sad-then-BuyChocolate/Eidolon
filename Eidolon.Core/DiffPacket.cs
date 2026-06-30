namespace Eidolon.Core;

public readonly record struct DiffPacket<T>
{
    public T Payload { get; init; }
    public short Multiplicity { get; init; } // +1 (Insert) or -1 (Delete)
    public long Lsn { get; init; }           // Logical Sequence Number (Watermark)
}
