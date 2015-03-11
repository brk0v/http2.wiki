First of all new interface

```go
// Pusher is an interface that http.ResponseWriters implement if they support server push
// When Push is called, it will send a push promise to the client, using the method, path and
// headers. It will then initiate the push by calling the server-level http.Handler
// for the path.
type Pusher interface {
	Push(method string, path string, h http.Header) error
}

func (w *responseWriter) Push(method string, path string, h http.Header) error {
	rws := w.rws
	if rws == nil {
		panic("Push called after Handler finished")
	}
	if h == nil {
		h = rws.req.Header
	}
	switch method {
	case "GET", "HEAD":
	default:
		return errors.New("http2: invalid method for push promise")
	}
	pp := pushPromise{
		reqpm: requestParam{
			stream:    rws.stream,
			header:    cloneHeader(h),
			method:    method,
			path:      path,
			scheme:    "https",
			authority: rws.req.Host,
		},
		done: rws.frameWriteCh,
	}
	return rws.conn.pushPromise(&pp)
}
```

Create `pushPromise` struct with req params and error chanel:

```go
type pushPromise struct {
	reqpm requestParam
	done  chan error
}
```

where `rws := w.rws`:

```go
// responseWriter is the http.ResponseWriter implementation.  It's
// intentionally small (1 pointer wide) to minimize garbage.  The
// responseWriterState pointer inside is zeroed at the end of a
// request (in handlerDone) and calls on the responseWriter thereafter
// simply crash (caller's mistake), but the much larger responseWriterState
// and buffers are reused between multiple requests.
type responseWriter struct {
	rws *responseWriterState
}
```

and:

```go
type responseWriterState struct {
	// immutable within a request:
	stream *stream
	req    *http.Request
	body   *requestBody // to close at end of request, if DATA frames didn't
	conn   *serverConn

	// TODO: adjust buffer writing sizes based on server config, frame size updates from peer, etc
	bw *bufio.Writer // writing to a chunkWriter{this *responseWriterState}

	// mutated by http.Handler goroutine:
	handlerHeader http.Header // nil until called
	snapHeader    http.Header // snapshot of handlerHeader at WriteHeader time
	status        int         // status code passed to WriteHeader
	wroteHeader   bool        // WriteHeader called (explicitly or implicitly). Not necessarily sent to user yet.
	sentHeader    bool        // have we sent the header frame?
	handlerDone   bool        // handler has finished
	curWrite      writeData
	frameWriteCh  chan error // re-used whenever we need to block on a frame being written

	closeNotifierMu sync.Mutex // guards closeNotifierCh
	closeNotifierCh chan bool  // nil until first used
}
```

so as we see `rws.conn.pushPromise(&pp)` call following. We get block on `sc.pushPromiseCh`.  Then we block on reading from `pp.done`. (TODO) What we block on this gorutine?.

```go
func (sc *serverConn) pushPromise(pp *pushPromise) error {
	sc.serveG.checkNotOn() // NOT
	st := pp.reqpm.stream
	select {
	case sc.pushPromiseCh <- pp:
	case <-sc.doneServing:
		return errClientDisconnected
	case <-st.cw:
		return errStreamBroken
	}

	select {
	case err := <-pp.done:
		return err
	case <-sc.doneServing:
		return errClientDisconnected
	case <-st.cw:
		return errStreamBroken
	}

}
```

pushPromiseCh creates here: 

```go
func (srv *Server) handleConn(hs *http.Server, c net.Conn, h http.Handler) {
	sc := &serverConn{
		srv:              srv,
		hs:               hs,
		conn:             c,
		remoteAddrStr:    c.RemoteAddr().String(),
		bw:               newBufferedWriter(c),
		handler:          h,
		streams:          make(map[uint32]*stream),
		maxPushID:        2,
		readFrameCh:      make(chan frameAndGate),
		readFrameErrCh:   make(chan error, 1), // must be buffered for 1
		wantWriteFrameCh: make(chan frameWriteMsg, 8),
		pushPromiseCh:    make(chan *pushPromise, 1),
```

And serving on main server loop:

```go
	for {
		select {
		case wm := <-sc.wantWriteFrameCh:
			sc.writeFrame(wm)
		case pp := <-sc.pushPromiseCh:
			sc.startPushPromise(pp)
```

And processing push:

```go
var ErrPushDisabled = errors.New("http2: push attempted on connection where it is disabled")

func (sc *serverConn) startPushPromise(pp *pushPromise) {
	sc.serveG.check()
	if !sc.pushEnabled {
		pp.done <- ErrPushDisabled // unblock pushPromise func
		return
	}
	assocStream := pp.reqpm.stream
	promiseid := sc.maxPushID
	sc.maxPushID += 2
	sc.curOpenPushStreams++

	// create the stream that is going to be pushed
	st := &stream{
		id:    promiseid,
		state: stateResvLocal,
	}
	st.flow.conn = &sc.flow
	st.flow.add(sc.initialWindowSize)
	st.cw.Init()
	sc.streams[promiseid] = st

	// TODO(dmorsing): figure out if priority is
	// a factor between the initiating stream and
	// the pushed one

	// A bit ugly: we use the stream field in
	// reqpm to tell us which stream initiated this
	// push, then overwrite it here with the created
	// stream
	pp.reqpm.stream = st

	// We need to make sure that the push
	// promise frame was sent to the client
	// before we start handler.
	// Otherwise, we might send the headers
	// for the response before the push promise.
	starthandlerCh := make(chan error, 1)
	sc.writeFrame(frameWriteMsg{
		&writePPHeaders{
			streamID: assocStream.id,
			reqpm:    &pp.reqpm,
		},
		assocStream,
		starthandlerCh})
	rw, req, err := sc.newWriterAndRequest(&pp.reqpm)
	if err != nil {
		panic("Created bad request for push")
	}
	go func() {
		select {
		case <-sc.doneServing:
			return
		case <-st.cw:
			return
		case err := <-starthandlerCh:
			pp.done <- err
			if err != nil {
				return
			}
		}
		sc.runHandler(rw, req)
	}()
}
```