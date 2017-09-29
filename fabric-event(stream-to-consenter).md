# 摘要
`stream to consenter`的过程主要是：
1. 通过`func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error)`初始化一个`peer`，在初始化`peer`的过程中，通过函数之间的层层调用`peer.chatWithSomePeers(peerNodes)`>>`p.chatWithPeer(address)`>>`err = p.handleChat(ctx, stream, true)`>>`in, err := stream.Recv()`使`peer`从`stream`里面得到消息。
2. 接着在`func (p *Impl) handleChat(ctx context.Context, stream ChatStream, initiatedStream bool) error`里，`handler`通过调用`err = handler.HandleMessage(in)`对消息进行处理，将消息放入`handler.consenterChan`，`handler.consenterChan`是一个`channel`。
3. 在`func (fan *MessageFan) AddFaninChannel(channel <-chan *Message) `里将消息从`handler.consenterChan`里取出来放入`fan.out`，`fan.out`是一个channel。
4. 在`func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error)`通过一个`for`循环把从`fan.out`取出的消息传送给`engine.consenter`。
