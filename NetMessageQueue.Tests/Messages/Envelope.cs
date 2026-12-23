namespace NetMessageQueue.Tests.Messages
{
    class Envelope<T>
    {
        public T? Payload { get; set; }
    }
}
