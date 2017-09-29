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
返回了`func NewConsensusHandler(coord peer.MessageHandlerCoordinator,stream peer.ChatStream, initiatedStream bool) (peer.MessageHandler, error)`的返回值，这里还没有向`NewConsensusHandler`传递`stream`等参数，参数的传递过程在“`peer.chatWithSomePeers(peerNodes)`”分栏中说明。
## `peer.chatWithSomePeers(peerNodes)`
在通过`func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error)`初始化一个`peer`时，`peer`调用了函数
```
func (p *Impl) chatWithSomePeers(addresses []string) {
	
	for _, address := range addresses {
               ...
	       go p.chatWithPeer(address)
	}
        ...
}
```
进一步调用了
```
func (p *Impl) chatWithPeer(address string) error {
	...
	ctx := context.Background()
	stream, err := serverClient.Chat(ctx)
        ...
	err = p.handleChat(ctx, stream, true)
	...
}
```
在这里，初始化了`ctx`和`stream`,并把他们作为参数传递给了`func handleChat()`
```
func (p *Impl) handleChat(ctx context.Context, stream ChatStream, initiatedStream bool) error {
        ...
	handler, err := p.handlerFactory(p, stream, initiatedStream)
	...
	for {
		in, err := stream.Recv()
		if err == io.EOF {
			peerLogger.Debug("Received EOF, ending Chat")
			return nil
		}
		if err != nil {
			e := fmt.Errorf("Error during Chat, stopping handler: %s", err)
			peerLogger.Error(e.Error())
			return e
		}
		err = handler.HandleMessage(in)
		if err != nil {
			peerLogger.Errorf("Error handling message: %s", err)
			//return err
		}
	}
}
```
在这里，首先通过`handler, err := p.handlerFactory(p, stream, initiatedStream)`初始化了一个`handler`，`p.handlerFactory`最先是在`func NewPeerWithEngine(secHelperFunc func() crypto.Peer, engFactory EngineFactory) (peer *Impl, err error)`中定义，就像在上一个分栏“ `peer.handlerFactory = peer.engine.GetHandlerFactory()`”中所说，函数层层调用、参数层层传递到了`func NewConsensusHandler(coord peer.MessageHandlerCoordinator,stream peer.ChatStream, initiatedStream bool) (peer.MessageHandler, error)`：
```
func NewConsensusHandler(coord peer.MessageHandlerCoordinator,
	stream peer.ChatStream, initiatedStream bool) (peer.MessageHandler, error) {

	peerHandler, err := peer.NewPeerHandler(coord, stream, initiatedStream) 
        ...
	handler := &ConsensusHandler{
		MessageHandler: peerHandler,
		coordinator:    coord,
	}

	...

	handler.consenterChan = make(chan *util.Message, consensusQueueSize)
	getEngineImpl().consensusFan.AddFaninChannel(handler.consenterChan)

	return handler, nil
}
```
在这里，实例化了`handler`，并创建了一个能够传递`Message`类型变量的管道给了`handler.consenterChan`,然后把它作为参数传递给了
```
func (fan *MessageFan) AddFaninChannel(channel <-chan *Message) {
        ...
	fan.ins = append(fan.ins, channel)

	go func() {
		for msg := range channel {
			fan.out <- msg
		}
                ...
	}()
}
```
在这里，把`handler.consenterChan`记为`channel`加入到了`MessageFan`的管道数组`ins`里，并启动一个线程，不断的把`msg`放入到`out`管道里，想要从`out`里读取消息就如前面所说，在func GetEngine(coord peer.MessageHandlerCoordinator) (peer.Engine, error)里通过一个`for`循环从out里读取。
```
for msg := range engine.consensusFan.GetOutChannel() {
				engine.consenter.RecvMsg(msg.Msg, msg.Sender)
			}
```
那么，消息是怎么进入到`handler.consenterChan`里的呢？再返回来看`func (p *Impl) handleChat(ctx context.Context, stream ChatStream, initiatedStream bool) error`:
```
func (p *Impl) handleChat(ctx context.Context, stream ChatStream, initiatedStream bool) error {
        ...
	handler, err := p.handlerFactory(p, stream, initiatedStream)
	...
	for {
		in, err := stream.Recv()
		...
		err = handler.HandleMessage(in)
		if err != nil {
			peerLogger.Errorf("Error handling message: %s", err)
			//return err
		}
	}
}
```
从`stream`里得到消息放入`in`，把`in`交给了`handler.HandleMessage(in)`,在`consensus/helper/handler.go`里的`func (handler *ConsensusHandler) HandleMessage(msg *pb.Message) error`通过`handler.consenterChan <- &util.Message`把消息放入到了`handler.HandleMessage(in)`里。


