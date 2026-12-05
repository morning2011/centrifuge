package centrifuge

// Integration tests for the server's bidirectional emulation transport
// (EmulationHandler, see emulation.go).
//
// The protocol models a browser client whose server-to-client traffic flows over
// one long-lived HTTP response (SSE or a length-framed HTTP stream), while
// client commands are POSTed to the separate emulation endpoint carrying the
// ConnectResult.node/session coordinates. The HTTP status of that POST only
// means the emulation request was accepted and routed to the node holding the
// session; the command outcome (acknowledgment, error, or publication) always
// arrives on the original downstream connection. These tests pin that contract
// for both the event-stream (JSON/SSE) client and the binary-frame
// (application/octet-stream, uvarint-framed protobuf) streaming client, plus
// session-scoped routing and downstream cancellation.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

const (
	bidiEmuPath         = "/emulation"
	bidiSSEPath         = "/connection/sse"
	bidiStreamPath      = "/connection/http_stream"
	bidiLiveChannel     = "bidi-live-channel"
	bidiDeniedChannel   = "bidi-denied-channel"
	bidiGhostChannel    = "bidi-ghost-channel"
	bidiReadTimeout     = 5 * time.Second
	bidiWaitGoneTimeout = 5 * time.Second
	bidiNoMessageWindow = 700 * time.Millisecond
)

// bidiEmuEnv wires one Node with the three HTTP endpoints used by the
// bidirectional emulation scenario: SSE downstream, binary HTTP-stream
// downstream and the emulation command endpoint, all on one httptest server.
type bidiEmuEnv struct {
	t         *testing.T
	node      *Node
	server    *httptest.Server
	emuURL    string
	sseURL    string
	streamURL string

	// emuClient is used for the command POSTs; the stream client intentionally
	// has no overall timeout because the downstream response stays open for
	// the whole session (its lifetime is bounded by the request context).
	emuClient    *http.Client
	streamClient *http.Client
}

func newBidiEmuEnv(t *testing.T, deniedChannels ...string) *bidiEmuEnv {
	t.Helper()

	node, err := New(Config{
		LogLevel:   LogLevelInfo,
		LogHandler: func(LogEntry) {},
	})
	require.NoError(t, err)

	denied := make(map[string]struct{}, len(deniedChannels))
	for _, ch := range deniedChannels {
		denied[ch] = struct{}{}
	}

	node.OnConnecting(func(ctx context.Context, event ConnectEvent) (ConnectReply, error) {
		return ConnectReply{Credentials: &Credentials{UserID: "bidi-user"}}, nil
	})
	node.OnConnect(func(client *Client) {
		// A SubscribeHandler must be installed: without one the server answers
		// subscribe commands with ErrorNotAvailable. The policy rejects the
		// configured channels so a test can tell "request accepted" from
		// "subscription effective".
		client.OnSubscribe(func(event SubscribeEvent, cb SubscribeCallback) {
			if _, ok := denied[event.Channel]; ok {
				cb(SubscribeReply{}, errors.New("bidi: subscription denied by test policy"))
				return
			}
			cb(SubscribeReply{}, nil)
		})
	})

	require.NoError(t, node.Run())
	t.Cleanup(func() { _ = node.Shutdown(context.Background()) })

	mux := http.NewServeMux()
	mux.Handle(bidiEmuPath, NewEmulationHandler(node, EmulationConfig{}))
	// The test clients only read the downstream and drive commands through the
	// emulation endpoint, so they never answer application pings. Pin long
	// ping/pong periods: the package test binary shrinks the zero-value
	// defaults to 1s/500ms (see config_test.go init), which would otherwise
	// tear the still-open downstream down with "no pong" before the assertions
	// finish. This matches the long-interval setup used by the handler tests.
	longPingPong := PingPongConfig{PingInterval: time.Hour, PongTimeout: time.Minute}
	mux.Handle(bidiSSEPath, NewSSEHandler(node, SSEConfig{PingPongConfig: longPingPong}))
	mux.Handle(bidiStreamPath, NewHTTPStreamHandler(node, HTTPStreamConfig{PingPongConfig: longPingPong}))

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	return &bidiEmuEnv{
		t:            t,
		node:         node,
		server:       server,
		emuURL:       server.URL + bidiEmuPath,
		sseURL:       server.URL + bidiSSEPath,
		streamURL:    server.URL + bidiStreamPath,
		emuClient:    &http.Client{Timeout: 10 * time.Second},
		streamClient: &http.Client{},
	}
}

// bidiDownstream is one open server-to-client response with a pump goroutine
// that decodes protocol.Reply values and exposes them to the test.
type bidiDownstream struct {
	t       *testing.T
	body    io.ReadCloser
	replies chan *protocol.Reply
	errs    chan error
	cancel  context.CancelFunc

	closeOnce sync.Once
}

func (d *bidiDownstream) close() {
	d.closeOnce.Do(func() {
		if d.cancel != nil {
			d.cancel()
		}
		_ = d.body.Close()
	})
}

func (d *bidiDownstream) sendErr(err error) {
	select {
	case d.errs <- err:
	default:
	}
}

// waitFor reads frames until match finds a reply (or the timeout elapses).
// Unmatched replies are kept in the diagnostic dump but skipped.
func (d *bidiDownstream) waitFor(timeout time.Duration, desc string, match func(*protocol.Reply) bool) *protocol.Reply {
	d.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	var skipped []*protocol.Reply
	for {
		select {
		case reply := <-d.replies:
			if match(reply) {
				return reply
			}
			skipped = append(skipped, reply)
		case err := <-d.errs:
			d.t.Fatalf("bidi downstream %s: read failed: %v; skipped replies: %s", desc, err, bidiDumpReplies(skipped))
		case <-timer.C:
			d.t.Fatalf("bidi downstream %s: timed out after %s waiting for matching reply; skipped replies: %s",
				desc, timeout, bidiDumpReplies(skipped))
		}
	}
}

// assertNoMatch fails if a frame matching match arrives within the window.
// It is used to prove that a stale/dropped command produces no reply and that
// an unrelated channel's publication is not delivered.
func (d *bidiDownstream) assertNoMatch(window time.Duration, desc string, match func(*protocol.Reply) bool) {
	d.t.Helper()
	timer := time.NewTimer(window)
	defer timer.Stop()

	var extra []*protocol.Reply
	for {
		select {
		case reply := <-d.replies:
			if match(reply) {
				d.t.Fatalf("bidi downstream %s: unexpected matching reply within %s: %+v", desc, window, reply)
			}
			extra = append(extra, reply)
		case err := <-d.errs:
			d.t.Fatalf("bidi downstream %s: unexpected stream error while asserting absence: %v", desc, err)
		case <-timer.C:
			return
		}
	}
}

func bidiDumpReplies(replies []*protocol.Reply) string {
	if len(replies) == 0 {
		return "<none>"
	}
	parts := make([]string, 0, len(replies))
	for _, r := range replies {
		parts = append(parts, fmt.Sprintf("{id=%d err=%v connect=%v subscribe=%v push=%v}",
			r.GetId(), r.GetError(), r.GetConnect() != nil, r.GetSubscribe() != nil, r.GetPush() != nil))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func bidiMatchReplyID(id uint32) func(*protocol.Reply) bool {
	return func(r *protocol.Reply) bool { return r != nil && r.GetId() == id }
}

func bidiMatchPublication(channel string) func(*protocol.Reply) bool {
	return func(r *protocol.Reply) bool {
		push := r.GetPush()
		return push != nil && push.GetPub() != nil && push.GetChannel() == channel
	}
}

// openSSE opens the browser-style event-stream downstream: the Connect command
// is carried in the cf_connect query parameter of a GET, exactly as the
// Centrifuge browser client does.
func (e *bidiEmuEnv) openSSE(parent context.Context) *bidiDownstream {
	e.t.Helper()

	connectJSON, err := json.Marshal(&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{}})
	require.NoError(e.t, err)

	u, err := url.Parse(e.sseURL)
	require.NoError(e.t, err)
	query := u.Query()
	query.Set(connectUrlParam, string(connectJSON))
	u.RawQuery = query.Encode()

	ctx, cancel := context.WithCancel(parent)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	require.NoError(e.t, err)

	resp, err := e.streamClient.Do(req)
	require.NoError(e.t, err)
	require.Equal(e.t, http.StatusOK, resp.StatusCode)
	require.Contains(e.t, resp.Header.Get("Content-Type"), "text/event-stream")

	d := &bidiDownstream{
		t:       e.t,
		body:    resp.Body,
		replies: make(chan *protocol.Reply, 128),
		errs:    make(chan error, 1),
		cancel:  cancel,
	}
	e.t.Cleanup(d.close)

	decoder := newSSEStreamDecoder(resp.Body)
	go func() {
		for {
			msg, err := decoder.decode()
			if err != nil {
				d.sendErr(err)
				return
			}
			// The handler writes a leading "\r\n" and separates events with a
			// blank line; both decode as empty Data and are ignored.
			if len(msg.Data) == 0 {
				continue
			}
			var reply protocol.Reply
			if err := json.Unmarshal(msg.Data, &reply); err != nil {
				d.sendErr(fmt.Errorf("unmarshal SSE reply: %w (data=%q)", err, msg.Data))
				return
			}
			d.replies <- &reply
		}
	}()

	return d
}

// openProtobufStream opens the binary-frame streaming downstream: the Connect
// command is a uvarint-length-prefixed protobuf frame POSTed with
// application/octet-stream, and replies use the same framing.
func (e *bidiEmuEnv) openProtobufStream(parent context.Context) *bidiDownstream {
	e.t.Helper()

	connectFrame, err := protocol.NewProtobufCommandEncoder().Encode(
		&protocol.Command{Id: 1, Connect: &protocol.ConnectRequest{}})
	require.NoError(e.t, err)

	ctx, cancel := context.WithCancel(parent)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.streamURL, bytes.NewReader(connectFrame))
	require.NoError(e.t, err)
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := e.streamClient.Do(req)
	require.NoError(e.t, err)
	require.Equal(e.t, http.StatusOK, resp.StatusCode)

	d := &bidiDownstream{
		t:       e.t,
		body:    resp.Body,
		replies: make(chan *protocol.Reply, 128),
		errs:    make(chan error, 1),
		cancel:  cancel,
	}
	e.t.Cleanup(d.close)

	decoder := newProtobufStreamCommandDecoder(resp.Body)
	go func() {
		for {
			reply, _, err := decoder.decode()
			if err != nil {
				d.sendErr(err)
				return
			}
			d.replies <- reply
		}
	}()

	return d
}

// postEmulationJSON sends a JSON EmulationRequest. For the JSON connection
// protocol, EmulationRequest.Data is a JSON string containing the encoded
// command(s).
func (e *bidiEmuEnv) postEmulationJSON(nodeID, session string, command *protocol.Command) int {
	e.t.Helper()

	commandJSON, err := json.Marshal(command)
	require.NoError(e.t, err)
	dataField, err := json.Marshal(string(commandJSON))
	require.NoError(e.t, err)

	body, err := json.Marshal(&protocol.EmulationRequest{
		Node:    nodeID,
		Session: session,
		Data:    dataField,
	})
	require.NoError(e.t, err)
	return e.postEmulation("application/json", body)
}

// postEmulationProtobuf sends a protobuf EmulationRequest with
// application/octet-stream; Data is the raw uvarint-framed command in the
// connection protocol's binary frame format.
func (e *bidiEmuEnv) postEmulationProtobuf(nodeID, session string, command *protocol.Command) int {
	e.t.Helper()

	commandFrame, err := protocol.NewProtobufCommandEncoder().Encode(command)
	require.NoError(e.t, err)

	body, err := (&protocol.EmulationRequest{
		Node:    nodeID,
		Session: session,
		Data:    commandFrame,
	}).MarshalCF()
	require.NoError(e.t, err)
	return e.postEmulation("application/octet-stream", body)
}

func (e *bidiEmuEnv) postEmulation(contentType string, body []byte) int {
	e.t.Helper()

	req, err := http.NewRequest(http.MethodPost, e.emuURL, bytes.NewReader(body))
	require.NoError(e.t, err)
	req.Header.Set("Content-Type", contentType)

	resp, err := e.emuClient.Do(req)
	require.NoError(e.t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func bidiConnectSession(t *testing.T, d *bidiDownstream) (nodeID, session string) {
	t.Helper()
	connectReply := d.waitFor(bidiReadTimeout, "connect reply", bidiMatchReplyID(1))
	require.NotNil(t, connectReply.Connect, "expected Connect result, got %+v", connectReply)
	require.Equal(t, uint32(1), connectReply.Id)
	require.NotEmpty(t, connectReply.Connect.Node, "ConnectResult.node must identify the serving node")
	require.NotEmpty(t, connectReply.Connect.Session, "ConnectResult.session must identify the emulation session")
	return connectReply.Connect.Node, connectReply.Connect.Session
}

func bidiSessionExists(node *Node, session string) bool {
	_, ok := node.Hub().clientBySession(session)
	return ok
}

func bidiWaitSessionGone(t *testing.T, node *Node, session string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return !bidiSessionExists(node, session)
	}, bidiWaitGoneTimeout, 20*time.Millisecond,
		"session %q must be removed from the hub after the downstream is cancelled", session)
}

// bidiSessionScenario runs the same end-to-end contract against one downstream
// protocol. The two concrete tests below invoke it for SSE/JSON and for the
// binary protobuf stream.
type bidiSessionScenario struct {
	env       *bidiEmuEnv
	down      *bidiDownstream
	nodeID    string
	sessionID string
	postSub   func(id uint32, channel string) int
}

func bidiRunFullSessionScenario(t *testing.T, mode string) {
	t.Helper()

	env := newBidiEmuEnv(t, bidiDeniedChannel)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	scenario := &bidiSessionScenario{env: env}
	switch mode {
	case "sse-json":
		scenario.down = env.openSSE(ctx)
		scenario.nodeID, scenario.sessionID = bidiConnectSession(t, scenario.down)
		scenario.postSub = func(id uint32, channel string) int {
			return env.postEmulationJSON(scenario.nodeID, scenario.sessionID, &protocol.Command{
				Id:        id,
				Subscribe: &protocol.SubscribeRequest{Channel: channel},
			})
		}
	case "protobuf-stream":
		scenario.down = env.openProtobufStream(ctx)
		scenario.nodeID, scenario.sessionID = bidiConnectSession(t, scenario.down)
		scenario.postSub = func(id uint32, channel string) int {
			return env.postEmulationProtobuf(scenario.nodeID, scenario.sessionID, &protocol.Command{
				Id:        id,
				Subscribe: &protocol.SubscribeRequest{Channel: channel},
			})
		}
	default:
		t.Fatalf("unknown mode %q", mode)
	}

	// 1) The emulation POST returning 204 only means the upstream request was
	// accepted and routed. A subscription rejected by the application policy
	// still produces an error Reply on the downstream connection; the two
	// planes must not be conflated.
	status := scenario.postSub(2, bidiDeniedChannel)
	require.Equal(t, http.StatusNoContent, status,
		"[%s] emulation endpoint must acknowledge the command POST with 204", mode)
	deniedReply := scenario.down.waitFor(bidiReadTimeout, "denied subscribe reply (id=2)", bidiMatchReplyID(2))
	require.NotNil(t, deniedReply.Error,
		"[%s] rejected subscription must be reported as an error reply on the stream, got %+v", mode, deniedReply)
	require.Nil(t, deniedReply.Subscribe,
		"[%s] rejected subscription must not carry a Subscribe result", mode)
	require.Equal(t, 0, env.node.Hub().NumSubscribers(bidiDeniedChannel),
		"[%s] rejected channel must have no subscribers", mode)

	// The connection stays usable after the command-level error.
	// 2) A permitted subscription is effective only when its matching
	// acknowledgment arrives on the downstream connection.
	status = scenario.postSub(3, bidiLiveChannel)
	require.Equal(t, http.StatusNoContent, status,
		"[%s] emulation endpoint must acknowledge the subscribe POST with 204", mode)
	subscribeReply := scenario.down.waitFor(bidiReadTimeout, "subscribe ack (id=3)", bidiMatchReplyID(3))
	require.Nil(t, subscribeReply.Error,
		"[%s] permitted subscription must succeed, got error %+v", mode, subscribeReply.Error)
	require.NotNil(t, subscribeReply.Subscribe,
		"[%s] expected Subscribe result on the downstream connection, got %+v", mode, subscribeReply)
	require.Equal(t, 1, env.node.Hub().NumSubscribers(bidiLiveChannel),
		"[%s] the node must track the effective subscription", mode)
	require.True(t, bidiSessionExists(env.node, scenario.sessionID),
		"[%s] emulation session must remain registered", mode)

	// 3) A publication published server-side is pushed over the SAME downstream
	// connection that carried the connect and the subscribe acknowledgment.
	payload := []byte(`{"message":"bidi-push"}`)
	_, err := env.node.Publish(bidiLiveChannel, payload)
	require.NoError(t, err)

	publicationReply := scenario.down.waitFor(bidiReadTimeout, "publication on live channel",
		bidiMatchPublication(bidiLiveChannel))
	publication := publicationReply.GetPush().GetPub()
	require.NotNil(t, publication, "[%s] expected a publication push, got %+v", mode, publicationReply)
	require.Equal(t, bidiLiveChannel, publicationReply.GetPush().GetChannel(),
		"[%s] publication push must name the subscribed channel", mode)
	require.Equal(t, payload, []byte(publication.GetData()),
		"[%s] publication payload must round-trip unchanged", mode)

	// 4) Cancelling the downstream response ends the server transport and
	// removes the session; the emulation coordinate stops resolving.
	scenario.down.close()
	bidiWaitSessionGone(t, env.node, scenario.sessionID)
}

// TestEmulationBidi_SSEEventStream covers the browser-style event-stream
// client: long-lived SSE GET (cf_connect) receives the Connect ack, while the
// Subscribe command is delivered via a JSON emulation POST.
func TestEmulationBidi_SSEEventStream(t *testing.T) {
	t.Parallel()
	bidiRunFullSessionScenario(t, "sse-json")
}

// TestEmulationBidi_ProtobufBinaryStream covers the streaming client that uses
// binary frames on both the downstream (uvarint-framed protobuf replies) and
// the emulation POST (application/octet-stream EmulationRequest).
func TestEmulationBidi_ProtobufBinaryStream(t *testing.T) {
	t.Parallel()
	bidiRunFullSessionScenario(t, "protobuf-stream")
}

// TestEmulationBidi_StaleConnectionCommandDoesNotReachNewSession proves that
// emulation commands are scoped by the ConnectResult.session coordinate: after
// the old downstream connection is cancelled and its session removed, a command
// carrying the old session id is accepted by the HTTP endpoint (204) but
// dropped by the node and never reaches a freshly opened session.
func TestEmulationBidi_StaleConnectionCommandDoesNotReachNewSession(t *testing.T) {
	t.Parallel()

	env := newBidiEmuEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Old connection A: an SSE event stream.
	oldDown := env.openSSE(ctx)
	oldNodeID, oldSession := bidiConnectSession(t, oldDown)
	require.True(t, bidiSessionExists(env.node, oldSession))

	// The browser aborts the old response: the server must end that transport
	// and forget the session.
	oldDown.close()
	bidiWaitSessionGone(t, env.node, oldSession)

	// New connection B: a binary-frame streaming client (a reconnect).
	newDown := env.openProtobufStream(ctx)
	newNodeID, newSession := bidiConnectSession(t, newDown)
	require.True(t, bidiSessionExists(env.node, newSession))
	require.Equal(t, oldNodeID, newNodeID, "single-node test serves both connections from the same node")
	require.NotEqual(t, oldSession, newSession, "each downstream connection gets a distinct emulation session")

	// A subscription command addressed to the OLD session arrives through a
	// fresh emulation HTTP request. The endpoint still accepts it (204) ...
	status := env.postEmulationJSON(oldNodeID, oldSession, &protocol.Command{
		Id:        10,
		Subscribe: &protocol.SubscribeRequest{Channel: bidiGhostChannel},
	})
	require.Equal(t, http.StatusNoContent, status,
		"the emulation HTTP layer accepts the request regardless of session liveness")

	// ... but the old session is gone, so the command must not produce a reply
	// on the NEW connection and must not create a subscription anywhere.
	newDown.assertNoMatch(bidiNoMessageWindow, "stale subscribe id=10 on new stream", bidiMatchReplyID(10))
	require.Equal(t, 0, env.node.Hub().NumSubscribers(bidiGhostChannel),
		"stale-session command must not subscribe the ghost channel")
	require.False(t, bidiSessionExists(env.node, oldSession), "old session must not be resurrected")

	// The new session's own command is processed on the new connection.
	status = env.postEmulationProtobuf(newNodeID, newSession, &protocol.Command{
		Id:        11,
		Subscribe: &protocol.SubscribeRequest{Channel: bidiLiveChannel},
	})
	require.Equal(t, http.StatusNoContent, status)
	ack := newDown.waitFor(bidiReadTimeout, "new session subscribe ack (id=11)", bidiMatchReplyID(11))
	require.Nil(t, ack.Error, "new session subscribe must succeed: %+v", ack.Error)
	require.NotNil(t, ack.Subscribe)
	require.Equal(t, 1, env.node.Hub().NumSubscribers(bidiLiveChannel))

	// The live channel pushes to B ...
	livePayload := []byte(`{"hello":"new-session"}`)
	_, err := env.node.Publish(bidiLiveChannel, livePayload)
	require.NoError(t, err)
	livePub := newDown.waitFor(bidiReadTimeout, "live publication on new stream",
		bidiMatchPublication(bidiLiveChannel))
	require.Equal(t, livePayload, []byte(livePub.GetPush().GetPub().GetData()))

	// ... while the ghost channel targeted by the stale command delivers
	// nothing to B.
	_, err = env.node.Publish(bidiGhostChannel, []byte(`{"hello":"ghost"}`))
	require.NoError(t, err)
	newDown.assertNoMatch(bidiNoMessageWindow, "ghost publication on new stream",
		bidiMatchPublication(bidiGhostChannel))

	require.True(t, bidiSessionExists(env.node, newSession), "new session stays registered")
}

// TestEmulationBidi_DownstreamCancelEndsTransport verifies for both downstream
// protocols that cancelling the open response (client abort / context cancel)
// makes the server finish the transport and remove the session, and that a
// later emulation command for the dead session neither is processed nor
// revives it.
func TestEmulationBidi_DownstreamCancelEndsTransport(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"sse-json", "protobuf-stream"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			env := newBidiEmuEnv(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			var down *bidiDownstream
			switch mode {
			case "sse-json":
				down = env.openSSE(ctx)
			case "protobuf-stream":
				down = env.openProtobufStream(ctx)
			}
			nodeID, session := bidiConnectSession(t, down)
			require.True(t, bidiSessionExists(env.node, session))

			// Simulate the browser cancelling the continuously open response.
			down.close()
			bidiWaitSessionGone(t, env.node, session)

			// The emulation endpoint still answers 204 for a routed request, but
			// the survey handler finds no session and drops the command.
			status := env.postEmulationJSON(nodeID, session, &protocol.Command{
				Id:        2,
				Subscribe: &protocol.SubscribeRequest{Channel: bidiLiveChannel},
			})
			require.Equal(t, http.StatusNoContent, status)
			require.False(t, bidiSessionExists(env.node, session),
				"a command for a cancelled downstream must not recreate the session")
			require.Equal(t, 0, env.node.Hub().NumSubscribers(bidiLiveChannel),
				"a command for a cancelled downstream must not create a subscription")
		})
	}
}
