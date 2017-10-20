# Timer接口定义
在`consensus/util/events/events.go`里定义里有关`Timer`的两个接口，它们能够管理时间、激发一些事件。一个接口是`Timer`,对应的结构体实现是`timerImpl`;另外一个是`TimerFactory`,对应的结构体实现是`timerFactoryImpl`。`TimerFactory`里定义的函数能够创建`Timer`。
```
type Timer interface {
	SoftReset(duration time.Duration, event Event) // start a new countdown, only if one is not already started
	Reset(duration time.Duration, event Event)     // start a new countdown, clear any pending events
	Stop()                                         // stop the countdown, clear any pending events
	Halt()                                         // Stops the Timer thread
}

type TimerFactory interface {
	CreateTimer() Timer // Creates an Timer which is stopped
}
```
在`timerFactoryImpl`和`timerImpl`都定义了`manager Manager`，`manager`的作用是接收超时事件，并把这些事件交给`ProcessEvent()`处理。
# Timer的创建和事件的处理过程
在创建`pbftcore`的时候初始化了三个`Timer`：
```
func newPbftCore(id uint64, config *viper.Viper, consumer innerStack, etf events.TimerFactory) *pbftCore {
        ...  
	instance.newViewTimer = etf.CreateTimer()
	instance.vcResendTimer = etf.CreateTimer()
	instance.nullRequestTimer = etf.CreateTimer()
        ...
}
```
这三个`Timer`的作用到后面再详细描述。这里他们都调用了`TimerFactory`下面的成员函数`func (etf *timerFactoryImpl) CreateTimer() Timer`，在函数体里面执行`newTimerImpl(etf.manager)`：
```
// newTimer creates a new instance of timerImpl
func newTimerImpl(manager Manager) Timer {
	et := &timerImpl{
		startChan: make(chan *timerStart),
		stopChan:  make(chan struct{}),
		threaded:  threaded{make(chan struct{})},
		manager:   manager,
	}
	go et.loop()
	return et
}
```
1、该函数首先初始化了`Timer`，`timerImpl`的各个成员变量的作用如下：
* `startChan: make(chan *timerStart)`:该管道存放计时器开启的事件，管道的类型是`*timerStart`类型的：
```
type timerStart struct {
	hard     bool          // 是否重置计时器？
	event    Event         // 想放入manager.events管道里的事件
	duration time.Duration // 在把该事件放入manager.events之前需要等待多长时间
}
```
* `stopChan:  make(chan struct{})`: 该管道非空说明要停止计时。
* `threaded{make(chan struct{})}`：`thread`里面初始化了一个`exit chan struct{}`，允许线程从选择中断。

2、启动一个goroutine,调用了`func (et *timerImpl) loop()`,在这个里面循环对放入`timerImpl`下的各个管道里的事件（或结构体等）进行处理。
```
func (et *timerImpl) loop() {
	var eventDestChan chan<- Event //灵活指向manager.events
	var event Event

	for {
		// A little state machine, relying on the fact that nil channels will block on read/write indefinitely

		select {
		case start := <-et.startChan: //从startChan里取出想要发送到manager.events里的事件
			if et.timerChan != nil { //说明有准备要发送到manager.events里的事件
				if start.hard { //重置计时器
					logger.Debug("Resetting a running timer")
				} else {
					continue
				}
			}
			logger.Debug("Starting timer")
			et.timerChan = time.After(start.duration) //经过一段等于start.duration的时间后获得当前时间
			if eventDestChan != nil {
				logger.Debug("Timer cleared pending event")
			}
			event = start.event //获取事件，准备放入manager.events
			eventDestChan = nil
		case <-et.stopChan:
			if et.timerChan == nil && eventDestChan == nil {
				logger.Debug("Attempting to stop an unfired idle timer")
			}
			et.timerChan = nil
			logger.Debug("Stopping timer")
			if eventDestChan != nil {
				logger.Debug("Timer cleared pending event")
			}
			eventDestChan = nil
			event = nil
		case <-et.timerChan:
			logger.Debug("Event timer fired")
			et.timerChan = nil
			eventDestChan = et.manager.Queue() //获得manager.events（指针传递）
		case eventDestChan <- event: //把事件放入manager.events
			logger.Debug("Timer event delivered")
			eventDestChan = nil
		case <-et.exit:
			logger.Debug("Halting timer")
			return
		}
	}
}
```
# 事件的传入
通过调用`SoftReset()`、`Reset()`函数把事件放入`startChan`：
```
func (et *timerImpl) Reset(timeout time.Duration, event Event) {
	et.startChan <- &timerStart{
		duration: timeout,
		event:    event,
		hard:     true,
	}
}
```