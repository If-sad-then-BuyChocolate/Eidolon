namespace Eidolon.Core;

public interface IDataflowReceiver<T>
{
    void ReceivePacket(DiffPacket<T> packet);
}

public interface IDataflowNode<TIn, TOut> : IDataflowReceiver<TIn>
{
    void Subscribe(IDataflowReceiver<TOut> downstreamNode);
}
