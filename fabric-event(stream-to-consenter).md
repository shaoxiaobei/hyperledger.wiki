# 摘要
`stream to consenter`的过程主要是：
1. 通过`func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error)`初始化一个`peer`，在初始化`peer`的过程中，通过函数之间的层层调用`peer.chatWithSomePeers(peerNodes)`>>`p.chatWithPeer(address)`>>`err = p.handleChat(ctx, stream, true)`>>`in, err := stream.Recv()`使`peer`从`stream`里面得到消息。
2. 接着在`func (p *Impl) handleChat(ctx context.Context, stream ChatStream, initiatedStream bool) error`里，`handler`通过调用`err = handler.HandleMessage(in)`对消息进行处理，将消息放入`handler.consenterChan`，`handler.consenterChan`是一个`channel`。
3. 在`func (fan *MessageFan) AddFaninChannel(channel <-chan *Message) `里将消息从`handler.consenterChan`里取出来放入`fan.out`，`fan.out`是一个`channel`。
4. 在`func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error)`通过一个`for`循环把从`fan.out`取出的消息传送给`engine.consenter`。
# 详细过程
在`func serve(args []string) error`通过`peerServer, err = peer.NewPeerWithEngine(secHelperFunc, helper.GetEngine)`获得一个`peer`实例，`func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error)`在`core/peer/peer.go`:
```
func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error) {
	peer = new(Impl)
        ...
	peer.engine, err = engFactory(peer)
        ...
	peer.handlerFactory = peer.engine.GetHandlerFactory()
        ...
	peer.chatWithSomePeers(peerNodes)
	return peer, nil

}
```
下面从该函数里的这几条语句开始分析`stream to consenter`的过程。
## `peer = new(Impl)`
首先调用`go`语言里的内建函数`new()`初始化一个指向`Impl`类型的指针`peer`，`Impl`是一个结构体类型的参数，其中就包含`engine`、`handlerFactory`等成员变量。`Impl`定义在`core/peer/peer.go`里
```
type Impl struct {
	handlerFactory HandlerFactory
	handlerMap     *handlerMap
	ledgerWrapper  *ledgerWrapper
	secHelper      crypto.Peer
	engine         Engine
	isValidator    bool
	reconnectOnce  sync.Once
	discHelper     discovery.Discovery
	discPersist    bool
}
```
接下来对`peer.engine`进行初始化。
## `peer.engine, err = engFactory(peer)`
`engFactory`是`type EngineFactory func(MessageHandlerCoordinator) (Engine, error)`类型的实例，`MessageHandlerCoordinator`是一个接口。在`func serve(args []string) error`里的`peerServer, err = peer.NewPeerWithEngine(secHelperFunc, helper.GetEngine)`将`helper.GetEngine`赋值给了`engFactory`，`peer`实现了`MessageHandlerCoordinator`这个接口。
```
// GetEngine returns initialized peer.Engine
func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error) {
	var err error
	engineOnce.Do(func() {
		engine = new(EngineImpl)
		engine.helper = NewHelper(coord)
		engine.consenter = controller.NewConsenter(engine.helper)
		engine.helper.setConsenter(engine.consenter)
		engine.peerEndpoint, err = coord.GetPeerEndpoint()
		engine.consensusFan = util.NewMessageFan()

		go func() {
			logger.Debug("Starting up message thread for consenter")

			// The channel never closes, so this should never break
			for msg := range engine.consensusFan.GetOutChannel() {
				engine.consenter.RecvMsg(msg.Msg, msg.Sender)
			}
		}()
	})
	return engine, err
}

```
在`func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error) `里，首先利用`new`初始化了一个指向`EngineImpl`类型的指针`engine`：
```
type EngineImpl struct {
	consenter    consensus.Consenter
	helper       *Helper
	peerEndpoint *pb.PeerEndpoint
	consensusFan *util.MessageFan
}
```
`EngineImpl`是一个结构体，其中定义了`consenter`、`helper`、`consensusFan`等成员变量。其中`consensusFan`是`MessageFan`类型的一个指针，
```
type MessageFan struct {
	ins  []<-chan *Message
	out  chan *Message
	lock sync.Mutex
}
```
即，`MessageFan`是一个结构体，它包括定义了一个名为`out`的双向管道和一个名为`ins`的管道类型的数组。在`func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error) `里，启动了一个线程。在该线程内部有一个`for`循环，
```
for msg := range engine.consensusFan.GetOutChannel() {
				engine.consenter.RecvMsg(msg.Msg, msg.Sender)
			}
```
```
func (fan *MessageFan) GetOutChannel() <-chan *Message {
	return fan.out
}
```
`engine.consensusFan.GetOutChannel()`的返回值就是`MessageFan.out`类型的管道，`msg`不断的从管道里读取消息给`consenter`。
## `peer.handlerFactory = peer.engine.GetHandlerFactory()`
这里初始化了`peer`的成员变量`handlerFactory`，`engine`通过
```
func (eng *EngineImpl) GetHandlerFactory() peer.HandlerFactory {
	return NewConsensusHandler
}
```
返回了`func NewConsensusHandler(coord peer.MessageHandlerCoordinator,stream peer.ChatStream, initiatedStream bool) (peer.MessageHandler, error)`的返回值，这里还没有向`NewConsensusHandler`传递`stream`等参数，参数的传递过程在下面的分栏说明。
## `peer.chatWithSomePeers(peerNodes)`