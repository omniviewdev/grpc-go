/*
 * Copyright 2026 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/experimental"
	"google.golang.org/grpc/internal/stubserver"
	"google.golang.org/grpc/internal/testutils"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

const receivePolicyMethod = "/grpc.testing.TestService/FullDuplexCall"

func hasPhysicalFrameTimeout(err error) bool {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == grpc.ReceivePolicyErrorDomain && info.Reason == grpc.PartialHTTP2DataFrameTimeoutReason {
			return true
		}
	}
	return false
}

type receiveTrackingPool struct {
	get chan *[]byte
	put chan *[]byte
}

func (p *receiveTrackingPool) Get(n int) *[]byte {
	b := make([]byte, n)
	p.get <- &b
	return &b
}

func (p *receiveTrackingPool) Put(b *[]byte) { p.put <- b }

func (s) TestReceivePolicyTCP(t *testing.T) {
	const timeout = 150 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(receivePolicyMethod, 64), grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, timeout))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		for {
			_, err := s.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if err := s.Send(&testpb.StreamingOutputCallResponse{}); err != nil {
				return err
			}
		}
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	// Idle before the first byte must not start the timeout.
	time.Sleep(2 * timeout)
	if err := st.fr.WriteData(1, false, []byte{0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatal(err)
		}
		if d, ok := f.(*http2.DataFrame); ok && d.StreamID == 1 {
			break
		}
	}
	// Idle following an earlier complete message must also remain allowed.
	time.Sleep(2 * timeout)
	if err := st.fr.WriteData(1, false, []byte{0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	// Another stream sends an oversized declaration without its payload.
	st.writeHeadersGRPC(3, receivePolicyMethod, false)
	if err := st.fr.WriteData(3, false, []byte{0, 0, 0, 1, 0}); err != nil {
		t.Fatal(err)
	}
	// Fragmented header on a third stream must time out independently.
	st.writeHeadersGRPC(5, receivePolicyMethod, false)
	if err := st.fr.WriteData(5, false, []byte{0}); err != nil {
		t.Fatal(err)
	}
	// One DATA frame contains a complete message and an incomplete payload.
	st.writeHeadersGRPC(7, receivePolicyMethod, false)
	if err := st.fr.WriteData(7, false, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 1}); err != nil {
		t.Fatal(err)
	}
	// A method name without the initial slash is malformed. The server must
	// reject it as unimplemented instead of dispatching it past either scoped
	// policy.
	st.writeHeadersGRPC(9, strings.TrimPrefix(receivePolicyMethod, "/"), false)
	if err := st.fr.WriteData(9, false, []byte{0, 0, 0, 1, 0}); err != nil {
		t.Fatal(err)
	}
	st.writeHeadersGRPC(11, strings.TrimPrefix(receivePolicyMethod, "/"), false)
	if err := st.fr.WriteData(11, false, []byte{0}); err != nil {
		t.Fatal(err)
	}
	gotData := false
	gotStatus := map[uint32]string{}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (!gotData || len(gotStatus) < 5) {
		f, err := st.readFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *http2.DataFrame:
			if f.StreamID == 1 {
				gotData = true
			}
		case *http2.MetaHeadersFrame:
			for _, field := range f.Fields {
				if field.Name == "grpc-status" && (f.StreamID == 3 || f.StreamID == 5 || f.StreamID == 7 || f.StreamID == 9 || f.StreamID == 11) {
					gotStatus[f.StreamID] = field.Value
				}
			}
		}
	}
	if !gotData || gotStatus[3] != "8" || gotStatus[5] != "4" || gotStatus[7] != "4" || gotStatus[9] != "12" || gotStatus[11] != "12" {
		t.Fatalf("healthy data=%v, statuses=%v", gotData, gotStatus)
	}
	// The healthy stream remains usable after all failures.
	if err := st.fr.WriteData(1, true, []byte{0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatal(err)
		}
		if d, ok := f.(*http2.DataFrame); ok && d.StreamID == 1 {
			break
		}
	}
}

func (s) TestReceivePolicyCompressedExpansionTCP(t *testing.T) {
	const method = "/grpc.testing.TestService/UnaryCall"
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(method, 128))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{unaryCall: func(context.Context, *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
		return &testpb.SimpleResponse{}, nil
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err = testgrpc.NewTestServiceClient(cc).UnaryCall(ctx, &testpb.SimpleRequest{Payload: &testpb.Payload{Body: make([]byte, 4096)}}, grpc.UseCompressor("gzip"))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("got %v, want ResourceExhausted", err)
	}
}

// v1.85 compacts many small queued DATA buffers into one. A policy stream must
// still deliver every queued message exactly once when the handler reads late.
func (s) TestReceivePolicyCompactedBacklogTCP(t *testing.T) {
	const messages = 4000
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	counted := make(chan int, 1)
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(receivePolicyMethod, 64), grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 5*time.Second))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		<-release
		n := 0
		for {
			if _, err := s.Recv(); err != nil {
				if err != io.EOF {
					n = -1
				}
				counted <- n
				return nil
			}
			n++
		}
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	for range messages {
		if err := st.fr.WriteData(1, false, []byte{0, 0, 0, 0, 0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.fr.WriteData(1, true, nil); err != nil {
		t.Fatal(err)
	}
	// Let the transport queue the frames before the handler reads any of them.
	time.Sleep(300 * time.Millisecond)
	close(release)
	select {
	case n := <-counted:
		if n != messages {
			t.Fatalf("handler received %d messages, want %d", n, messages)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not finish reading the queued messages")
	}
}

// Unary methods share the streaming server path in v1.85, so the policy must
// bound both directions of a unary call without disturbing a healthy one.
func (s) TestReceivePolicyUnaryTCP(t *testing.T) {
	const method = "/grpc.testing.TestService/UnaryCall"
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(method, 256), grpc.MethodPartialMessageReadTimeout(method, time.Second))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{unaryCall: func(_ context.Context, in *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
		return &testpb.SimpleResponse{Payload: &testpb.Payload{Body: make([]byte, in.GetResponseSize())}}, nil
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := testgrpc.NewTestServiceClient(cc)
	call := func(requestBytes, responseBytes int) error {
		_, err := client.UnaryCall(ctx, &testpb.SimpleRequest{
			ResponseSize: int32(responseBytes),
			Payload:      &testpb.Payload{Body: make([]byte, requestBytes)},
		}, grpc.MaxCallRecvMsgSize(256), grpc.PartialMessageReadTimeout(time.Second))
		return err
	}
	if err := call(16, 16); err != nil {
		t.Fatalf("healthy unary call: %v", err)
	}
	if err := call(1024, 16); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized request: got %v, want ResourceExhausted", err)
	}
	if err := call(16, 1024); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized response: got %v, want ResourceExhausted", err)
	}
	if err := call(16, 16); err != nil {
		t.Fatalf("unary call after rejected calls: %v", err)
	}
}

// Tests that a request refused from its announced length, before the handler
// goroutine has tagged the RPC's context, reports its trailer to the stats
// handler on the tagged context.
func (s) TestReceivePolicyRefusalDuringStreamSetup(t *testing.T) {
	const method = "/grpc.testing.TestService/UnaryCall"
	type tagKey struct{}
	trailerTagged := make(chan bool, 1)
	sh := &testutils.StubStatsHandler{
		TagRPCF: func(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
			// Give the refusal time to overtake the handler goroutine.
			time.Sleep(defaultTestShortTimeout)
			return context.WithValue(ctx, tagKey{}, true)
		},
		HandleRPCF: func(ctx context.Context, rs stats.RPCStats) {
			if _, ok := rs.(*stats.OutTrailer); ok && !rs.IsClient() {
				trailerTagged <- ctx.Value(tagKey{}) != nil
			}
		},
	}
	ss := &stubserver.StubServer{
		UnaryCallF: func(context.Context, *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
			return &testpb.SimpleResponse{}, nil
		},
	}
	if err := ss.Start([]grpc.ServerOption{grpc.MethodMaxRecvMsgSize(method, 64), grpc.StatsHandler(sh)}); err != nil {
		t.Fatalf("Error starting endpoint server: %v", err)
	}
	defer ss.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	_, err := ss.Client.UnaryCall(ctx, &testpb.SimpleRequest{Payload: &testpb.Payload{Body: make([]byte, 128)}})
	if got, want := status.Code(err), codes.ResourceExhausted; got != want {
		t.Fatalf("UnaryCall() returned code %v, want %v", got, want)
	}
	select {
	case tagged := <-trailerTagged:
		if !tagged {
			t.Fatal("OutTrailer was reported on a context without the TagRPC value")
		}
	case <-ctx.Done():
		t.Fatal("Timeout waiting for the server's OutTrailer")
	}
}

// Tests that a request refused from its announced length is answered when the
// context that the tap handle returned for the stream has ended, whether the
// refusal comes before or after the handler goroutine has set the stream's
// context.
func (s) TestReceivePolicyRefusalWithEndedTapContext(t *testing.T) {
	type cancelKey struct{}
	cancelStream := func(ctx context.Context) { ctx.Value(cancelKey{}).(context.CancelFunc)() }
	for _, tc := range []struct {
		name           string
		endBeforeSetup bool
	}{
		{name: "before_set_context", endBeforeSetup: true},
		{name: "after_set_context"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh := &testutils.StubStatsHandler{
				TagRPCF: func(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
					if tc.endBeforeSetup {
						cancelStream(ctx)
						// Give the refusal time to arrive.
						time.Sleep(defaultTestShortTimeout)
					}
					return ctx
				},
			}
			tapHandle := func(ctx context.Context, _ *tap.Info) (context.Context, error) {
				ctx, cancel := context.WithCancel(ctx)
				return context.WithValue(ctx, cancelKey{}, cancel), nil
			}
			const calls = 20
			entered := make(chan struct{}, calls)
			release := make(chan struct{})
			// The handler does not read, so only the receive policy answers.
			ss := &stubserver.StubServer{
				FullDuplexCallF: func(stream testgrpc.TestService_FullDuplexCallServer) error {
					cancelStream(stream.Context())
					entered <- struct{}{}
					<-release
					return nil
				},
			}
			if err := ss.Start([]grpc.ServerOption{grpc.MethodMaxRecvMsgSize(receivePolicyMethod, 64), grpc.InTapHandle(tapHandle), grpc.StatsHandler(sh)}); err != nil {
				t.Fatalf("Error starting endpoint server: %v", err)
			}
			defer ss.Stop()
			defer close(release)

			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()
			// The server picks at random between two ready channels.
			for i := range calls {
				stream, err := ss.Client.FullDuplexCall(ctx)
				if err != nil {
					t.Fatalf("FullDuplexCall() %d failed: %v", i, err)
				}
				if !tc.endBeforeSetup {
					select {
					case <-entered:
					case <-ctx.Done():
						t.Fatal("Timeout waiting for the handler")
					}
				}
				if err := stream.Send(&testpb.StreamingOutputCallRequest{Payload: &testpb.Payload{Body: make([]byte, 128)}}); err != nil {
					t.Fatalf("Send() %d failed: %v", i, err)
				}
				_, err = stream.Recv()
				if got, want := status.Code(err), codes.ResourceExhausted; got != want {
					t.Fatalf("Recv() %d returned %v, want code %v", i, err, want)
				}
				if tc.endBeforeSetup {
					break
				}
			}
		})
	}
}

func (s) TestClientPartialMessageTimeoutTCP(t *testing.T) {
	for _, partial := range [][]byte{{0}, {0, 0, 0, 0, 3, 1}} {
		t.Run(string(rune(len(partial)+'0')), func(t *testing.T) {
			const timeout = 120 * time.Millisecond
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			done := make(chan struct{})
			defer close(done)
			go func() {
				c, err := lis.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				if _, err := io.ReadFull(c, make([]byte, len(http2.ClientPreface))); err != nil {
					return
				}
				fr := http2.NewFramer(c, c)
				if _, err := fr.ReadFrame(); err != nil {
					return
				}
				if fr.WriteSettings() != nil {
					return
				}
				for {
					f, err := fr.ReadFrame()
					if err != nil {
						return
					}
					if h, ok := f.(*http2.HeadersFrame); ok {
						var buf bytes.Buffer
						enc := hpack.NewEncoder(&buf)
						_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
						_ = enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "application/grpc"})
						if fr.WriteHeaders(http2.HeadersFrameParam{StreamID: h.StreamID, BlockFragment: buf.Bytes(), EndHeaders: true}) != nil {
							return
						}
						time.Sleep(2 * timeout)
						if fr.WriteData(h.StreamID, false, []byte{0, 0, 0, 0, 0}) != nil {
							return
						}
						if fr.WriteData(h.StreamID, false, partial) != nil {
							return
						}
						<-done
						return
					}
				}
			}()
			cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(timeout), grpc.MaxCallRecvMsgSize(64))
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); err != nil {
				t.Fatalf("idle receive: %v", err)
			}
			if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); status.Code(err) != codes.DeadlineExceeded || hasPhysicalFrameTimeout(err) {
				t.Fatalf("partial receive: %v", err)
			}
		})
	}
}

func (s) TestReceivePolicyBeforeApplicationReadTCP(t *testing.T) {
	const timeout = 100 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, timeout))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		<-s.Context().Done()
		return s.Context().Err()
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	if err := st.fr.WriteData(1, false, []byte{0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatal(err)
		}
		if h, ok := f.(*http2.MetaHeadersFrame); ok && h.StreamID == 1 {
			for _, field := range h.Fields {
				if field.Name == "grpc-status" {
					if field.Value != "4" {
						t.Fatalf("grpc-status=%s, want 4", field.Value)
					}
					return
				}
			}
		}
	}
}

func (s) TestReceivePolicyServeHTTPRefusalTCP(t *testing.T) {
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(receivePolicyMethod, 64))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{unaryCall: func(context.Context, *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
		return &testpb.SimpleResponse{}, nil
	}})
	defer srv.Stop()
	httpServer := httptest.NewUnstartedServer(srv)
	httpServer.EnableHTTP2 = true
	httpServer.StartTLS()
	defer httpServer.Close()
	cc, err := grpc.NewClient(strings.TrimPrefix(httpServer.URL, "https://"), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("configured ServeHTTP method: %v", err)
	}
	if _, err := testgrpc.NewTestServiceClient(cc).UnaryCall(ctx, &testpb.SimpleRequest{}); err != nil {
		t.Fatalf("unconfigured ServeHTTP method: %v", err)
	}
}

func (s) TestReceivePolicyPartialHTTP2FrameTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pool := &receiveTrackingPool{get: make(chan *[]byte, 4), put: make(chan *[]byte, 4)}
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 100*time.Millisecond), experimental.BufferPool(pool))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		_, err := s.Recv()
		return err
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	// Advertise a 16 KiB HTTP/2 DATA frame but send only the first
	// gRPC message-header byte, without completing that DATA frame.
	if _, err := conn.Write([]byte{0, 0x40, 0, 0, 0, 0, 0, 0, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var held *[]byte
	select {
	case held = <-pool.get:
	case <-time.After(time.Second):
		t.Fatal("DATA buffer was not acquired")
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		_, err := st.fr.ReadFrame()
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatalf("incomplete physical DATA frame did not close the connection: %v", err)
			}
			select {
			case returned := <-pool.put:
				if returned != held {
					t.Fatal("unexpected buffer returned")
				}
			case <-time.After(time.Second):
				t.Fatal("partial DATA buffer was not released")
			}
			return
		}
	}
}

func (s) TestClientPartialHTTP2FrameTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	closed := make(chan error, 1)
	go func() {
		c, err := lis.Accept()
		if err != nil {
			closed <- err
			return
		}
		defer c.Close()
		if _, err = io.ReadFull(c, make([]byte, len(http2.ClientPreface))); err != nil {
			closed <- err
			return
		}
		fr := http2.NewFramer(c, c)
		if _, err = fr.ReadFrame(); err != nil {
			closed <- err
			return
		}
		if err = fr.WriteSettings(); err != nil {
			closed <- err
			return
		}
		var first uint32
		for {
			frame, err := fr.ReadFrame()
			if err != nil {
				closed <- err
				return
			}
			h, ok := frame.(*http2.HeadersFrame)
			if !ok {
				continue
			}
			var buf bytes.Buffer
			enc := hpack.NewEncoder(&buf)
			_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
			_ = enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "application/grpc"})
			if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: h.StreamID, BlockFragment: buf.Bytes(), EndHeaders: true}); err != nil {
				closed <- err
				return
			}
			if first == 0 {
				first = h.StreamID
				continue
			}
			// Queue a complete unread response on the other stream.
			response := append([]byte{0, 0, 0, 0x10, 0}, make([]byte, 4096)...)
			if err := fr.WriteData(h.StreamID, false, response); err != nil {
				closed <- err
				return
			}
			if _, err := c.Write([]byte{0, 0x40, 0, 0, 0, 0, 0, 0, byte(first), 0}); err != nil {
				closed <- err
				return
			}
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			for {
				if _, err := fr.ReadFrame(); err != nil {
					closed <- err
					return
				}
			}
		}
	}()
	pool := &receiveTrackingPool{get: make(chan *[]byte, 8), put: make(chan *[]byte, 8)}
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), experimental.WithBufferPool(pool))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	other, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var queued *[]byte
	select {
	case queued = <-pool.get:
	case <-time.After(time.Second):
		t.Fatal("sibling DATA buffer was not acquired")
	}
	if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); status.Code(err) != codes.DeadlineExceeded || !hasPhysicalFrameTimeout(err) {
		t.Fatalf("partial physical frame: %v", err)
	}
	if err := <-closed; err == nil {
		t.Fatal("connection remained open")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("connection did not close: %v", err)
	}
	var released bool
	for !released {
		select {
		case b := <-pool.put:
			released = b == queued
		case <-time.After(time.Second):
			t.Fatal("sibling unread buffer was not released on transport failure")
		}
	}
	if err := other.RecvMsg(&testpb.StreamingOutputCallResponse{}); status.Code(err) != codes.Unavailable || !hasPhysicalFrameTimeout(err) {
		t.Fatalf("other stream on failed connection: %v", err)
	}
}

func (s) TestClientReceivePolicyCompressedTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(srv, &funcServer{unaryCall: func(context.Context, *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
		return &testpb.SimpleResponse{Payload: &testpb.Payload{Body: make([]byte, 4096)}}, nil
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	for _, tc := range []struct {
		name   string
		legacy bool
		code   codes.Code
	}{
		{"bounded expansion", false, codes.ResourceExhausted},
		{"legacy decompressor", true, codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
			if tc.legacy {
				opts = append(opts, grpc.WithDecompressor(grpc.NewGZIPDecompressor()))
			}
			cc, err := grpc.NewClient(lis.Addr().String(), opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err = testgrpc.NewTestServiceClient(cc).UnaryCall(ctx, &testpb.SimpleRequest{}, grpc.UseCompressor("gzip"), grpc.MaxCallRecvMsgSize(128))
			if status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
		})
	}
}

func (s) TestReceivePolicyReleasesUnreadBufferTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pool := &receiveTrackingPool{get: make(chan *[]byte, 4), put: make(chan *[]byte, 4)}
	received := make(chan struct{})
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 250*time.Millisecond), experimental.BufferPool(pool))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		if _, err := s.Recv(); err != nil {
			return err
		}
		close(received)
		<-s.Context().Done()
		return s.Context().Err()
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	data := append([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0x20, 0}, make([]byte, 4096)...)
	if err := st.fr.WriteData(1, false, data); err != nil {
		t.Fatal(err)
	}
	var held *[]byte
	select {
	case held = <-pool.get:
	case <-time.After(time.Second):
		t.Fatal("DATA buffer was not acquired")
	}
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("first message was not received")
	}
	select {
	case returned := <-pool.put:
		if returned != held {
			t.Fatal("unexpected buffer returned")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unread DATA buffer was not released after timeout")
	}
}

func (s) TestReceivePolicyOversizePartialHTTP2FrameTCP(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(fmt.Sprintf("complete=%v", complete), func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize(receivePolicyMethod, 64), grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 300*time.Millisecond))
			testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
				for {
					_, err := s.Recv()
					if err != nil {
						return err
					}
					if err := s.Send(&testpb.StreamingOutputCallResponse{}); err != nil {
						return err
					}
				}
			}})
			go srv.Serve(lis)
			defer srv.Stop()
			conn, err := net.Dial("tcp", lis.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			st := newServerTesterFromConn(t, conn)
			st.greet()
			st.writeHeadersGRPC(1, receivePolicyMethod, false)
			// The DATA frame declares 16 bytes; its first five bytes declare
			// an oversized gRPC message. Leave the physical frame unfinished.
			if _, err := conn.Write([]byte{0, 0, 16, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0}); err != nil {
				t.Fatal(err)
			}
			for {
				f, err := st.readFrame()
				if err != nil {
					t.Fatal(err)
				}
				h, ok := f.(*http2.MetaHeadersFrame)
				if !ok || h.StreamID != 1 {
					continue
				}
				found := false
				for _, field := range h.Fields {
					if field.Name == "grpc-status" {
						if field.Value != "8" {
							t.Fatalf("grpc-status=%s", field.Value)
						}
						found = true
					}
				}
				if found {
					break
				}
			}
			if !complete {
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				for {
					if _, err := st.fr.ReadFrame(); err != nil {
						if ne, ok := err.(net.Error); ok && ne.Timeout() {
							t.Fatalf("stalled DATA frame was not closed: %v", err)
						}
						return
					}
				}
			}
			if _, err := conn.Write(make([]byte, 11)); err != nil {
				t.Fatal(err)
			}
			st.writeHeadersGRPC(3, receivePolicyMethod, false)
			if err := st.fr.WriteData(3, false, []byte{0, 0, 0, 0, 0}); err != nil {
				t.Fatal(err)
			}
			for {
				f, err := st.readFrame()
				if err != nil {
					t.Fatalf("unrelated RPC failed after complete DATA frame: %v", err)
				}
				if d, ok := f.(*http2.DataFrame); ok && d.StreamID == 3 {
					return
				}
			}
		})
	}
}

func (s) TestReceivePolicyPaddedPhysicalFrameTCP(t *testing.T) {
	for _, cancelHandler := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelHandler), func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			release := make(chan struct{})
			pool := &receiveTrackingPool{get: make(chan *[]byte, 4), put: make(chan *[]byte, 4)}
			srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 500*time.Millisecond), experimental.BufferPool(pool))
			testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
				select {
				case <-release:
					return nil
				case <-s.Context().Done():
					return s.Context().Err()
				}
			}})
			go srv.Serve(lis)
			defer srv.Stop()
			conn, err := net.Dial("tcp", lis.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			st := newServerTesterFromConn(t, conn)
			st.greet()
			st.writeHeadersGRPC(1, receivePolicyMethod, false)
			payload := bytes.Repeat([]byte{0, 0, 0, 0, 0}, 820)
			length := 1 + len(payload) + 255
			header := []byte{byte(length >> 16), byte(length >> 8), byte(length), 0, byte(http2.FlagDataPadded), 0, 0, 0, 1, 255}
			if _, err := conn.Write(append(header, payload...)); err != nil {
				t.Fatal(err)
			}
			var held *[]byte
			select {
			case held = <-pool.get:
			case <-time.After(time.Second):
				t.Fatal("frame buffer was not acquired")
			}
			if cancelHandler {
				time.Sleep(100 * time.Millisecond)
				close(release)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			for {
				_, err := st.fr.ReadFrame()
				if err == nil {
					continue
				}
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					t.Fatalf("incomplete padding did not close connection: %v", err)
				}
				break
			}
			select {
			case returned := <-pool.put:
				if returned != held {
					t.Fatal("unexpected buffer returned")
				}
			case <-time.After(time.Second):
				t.Fatal("padded physical frame buffer was not released")
			}
		})
	}
}

func (s) TestClientReceivePolicyCancellationReleasesLastTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		c, err := lis.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		if _, err := io.ReadFull(c, make([]byte, len(http2.ClientPreface))); err != nil {
			return
		}
		fr := http2.NewFramer(c, c)
		if _, err := fr.ReadFrame(); err != nil {
			return
		}
		if fr.WriteSettings() != nil {
			return
		}
		for {
			f, err := fr.ReadFrame()
			if err != nil {
				return
			}
			h, ok := f.(*http2.HeadersFrame)
			if !ok {
				continue
			}
			var buf bytes.Buffer
			enc := hpack.NewEncoder(&buf)
			_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
			_ = enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "application/grpc"})
			if fr.WriteHeaders(http2.HeadersFrameParam{StreamID: h.StreamID, BlockFragment: buf.Bytes(), EndHeaders: true}) != nil {
				return
			}
			data := append([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0x20, 0}, make([]byte, 4096)...)
			if fr.WriteData(h.StreamID, false, data) != nil {
				return
			}
			<-done
			return
		}
	}()
	pool := &receiveTrackingPool{get: make(chan *[]byte, 8), put: make(chan *[]byte, 8)}
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), experimental.WithBufferPool(pool))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); err != nil {
		t.Fatal(err)
	}
	var held *[]byte
	select {
	case held = <-pool.get:
	case <-time.After(time.Second):
		t.Fatal("DATA buffer was not acquired")
	}
	cancel()
	select {
	case returned := <-pool.put:
		if returned != held {
			t.Fatal("unexpected buffer returned")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("client retained unread buffer after cancellation")
	}
}

func (s) TestClientReceivePolicyPreservesNormalTrailersTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		return s.Send(&testpb.StreamingOutputCallResponse{})
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); err != nil {
		t.Fatalf("queued response: %v", err)
	}
	if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); err != io.EOF {
		t.Fatalf("normal trailers: %v", err)
	}
}

// A non-gRPC response body is not a stream of gRPC messages. Its bytes must
// not be parsed against the receive limits, so the transport can still surface
// the HTTP status and the beginning of the body.
func (s) TestClientReceivePolicyNonGRPCResponseTCP(t *testing.T) {
	const htmlPayload = `<html><body>Hello World</body></html>`
	const wantErr = `unexpected HTTP status code received from server: 200 (OK); transport: received unexpected content-type "text/html"
data: "<html><body>Hello World</body></html>"`
	for _, test := range []struct {
		name     string
		callOpts []grpc.CallOption
	}{
		{"max_size", []grpc.CallOption{grpc.MaxCallRecvMsgSize(16)}},
		{"partial_message_timeout", []grpc.CallOption{grpc.PartialMessageReadTimeout(time.Second)}},
		{"both", []grpc.CallOption{grpc.MaxCallRecvMsgSize(16), grpc.PartialMessageReadTimeout(time.Second)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			hs := &httpServer{responses: []httpServerResponse{{
				headers:  [][]string{{":status", "200", "content-type", "text/html"}},
				payloads: [][]byte{[]byte(htmlPayload)},
			}}}
			hs.start(t, lis)
			cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err = testgrpc.NewTestServiceClient(cc).EmptyCall(ctx, &testpb.Empty{}, test.callOpts...)
			if status.Code(err) != codes.Unknown || status.Convert(err).Message() != wantErr {
				t.Fatalf("EmptyCall() = %v, want code Unknown with message %q", err, wantErr)
			}
		})
	}
}

func (s) TestReceivePolicyLogicalTimeoutWithNextFrameTCP(t *testing.T) {
	const timeout = 600 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, timeout))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		for {
			if _, err := s.Recv(); err != nil {
				return err
			}
			if err := s.Send(&testpb.StreamingOutputCallResponse{}); err != nil {
				return err
			}
		}
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	if err := st.fr.WriteData(1, false, []byte{0}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(timeout / 2)
	// Start a second physical DATA frame but do not send its byte yet.
	if _, err := conn.Write([]byte{0, 0, 1, 0, 0, 0, 0, 0, 1}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatalf("logical timeout closed connection: %v", err)
		}
		h, ok := f.(*http2.MetaHeadersFrame)
		if !ok || h.StreamID != 1 {
			continue
		}
		found := false
		for _, field := range h.Fields {
			if field.Name == "grpc-status" {
				if field.Value != "4" {
					t.Fatalf("grpc-status=%s", field.Value)
				}
				found = true
			}
		}
		if found {
			break
		}
	}
	if _, err := conn.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	st.writeHeadersGRPC(3, receivePolicyMethod, false)
	if err := st.fr.WriteData(3, false, []byte{0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatalf("unrelated RPC after logical timeout: %v", err)
		}
		if d, ok := f.(*http2.DataFrame); ok && d.StreamID == 3 {
			return
		}
	}
}

func (s) TestReceivePolicyServerDeadlineStatusTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	observed := make(chan error, 1)
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 3*time.Second))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		_, err := s.Recv()
		observed <- err
		return err
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeaders(http2.HeadersFrameParam{
		StreamID: 1,
		BlockFragment: st.encodeHeader(":method", "POST", ":path", receivePolicyMethod, ":authority", "localhost",
			"content-type", "application/grpc", "te", "trailers", "grpc-timeout", "500m"),
		EndHeaders: true,
	})
	select {
	case err := <-observed:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("server Recv status: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server Recv did not terminate")
	}
}

func (s) TestReceivePolicyUnconfiguredMethodTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodMaxRecvMsgSize("/unrelated.Service/Protected", 0), grpc.MethodPartialMessageReadTimeout("/unrelated.Service/Protected", 100*time.Millisecond))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		if _, err := s.Recv(); err != nil {
			return err
		}
		return s.Send(&testpb.StreamingOutputCallResponse{})
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	time.Sleep(300 * time.Millisecond)
	if err := st.fr.WriteData(1, false, []byte{0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := st.readFrame()
		if err != nil {
			t.Fatalf("unconfigured RPC: %v", err)
		}
		if d, ok := f.(*http2.DataFrame); ok && d.StreamID == 1 {
			return
		}
	}
}

func (s) TestReceivePolicyCancelBeforeDeadlineTCP(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	started, canceled, allowRead := make(chan struct{}), make(chan struct{}), make(chan struct{})
	observed := make(chan error, 1)
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, 3*time.Second))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		close(started)
		<-s.Context().Done()
		close(canceled)
		<-allowRead
		_, err := s.Recv()
		observed <- err
		return err
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeaders(http2.HeadersFrameParam{
		StreamID: 1,
		BlockFragment: st.encodeHeader(":method", "POST", ":path", receivePolicyMethod, ":authority", "localhost",
			"content-type", "application/grpc", "te", "trailers", "grpc-timeout", "500m"),
		EndHeaders: true,
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("server handler did not start")
	}
	if err := st.fr.WriteRSTStream(1, http2.ErrCodeCancel); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("server did not observe cancellation")
	}
	time.Sleep(600 * time.Millisecond)
	close(allowRead)
	select {
	case err := <-observed:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("cancel before deadline: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("server Recv did not return")
	}
}

func (s) TestReceivePolicySlowDripPhysicalFrameTCP(t *testing.T) {
	const timeout = 400 * time.Millisecond
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.MethodPartialMessageReadTimeout(receivePolicyMethod, timeout))
	testgrpc.RegisterTestServiceServer(srv, &funcServer{fullDuplexCall: func(s testgrpc.TestService_FullDuplexCallServer) error {
		<-s.Context().Done()
		return s.Context().Err()
	}})
	go srv.Serve(lis)
	defer srv.Stop()
	conn, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	st := newServerTesterFromConn(t, conn)
	st.greet()
	st.writeHeadersGRPC(1, receivePolicyMethod, false)
	started := time.Now()
	if _, err := conn.Write([]byte{0, 0x40, 0, 0, 0, 0, 0, 0, 1, 0}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(60 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if _, err := conn.Write([]byte{0}); err != nil {
					return
				}
			}
		}
	}()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		_, err := st.fr.ReadFrame()
		if err == nil {
			continue
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatalf("slow-drip frame remained open: %v", err)
		}
		if elapsed := time.Since(started); elapsed < timeout/2 || elapsed > 1400*time.Millisecond {
			t.Fatalf("unexpected physical-frame deadline: %v", elapsed)
		}
		return
	}
}

func (s) TestClientReceivePolicyCancelAfterTrailersTCP(t *testing.T) {
	for _, mode := range []string{"unread", "last", "concurrent"} {
		t.Run(mode, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer lis.Close()
			processed := make(chan error, 1)
			done := make(chan struct{})
			defer close(done)
			go func() {
				c, err := lis.Accept()
				if err != nil {
					processed <- err
					return
				}
				defer c.Close()
				if _, err := io.ReadFull(c, make([]byte, len(http2.ClientPreface))); err != nil {
					processed <- err
					return
				}
				fr := http2.NewFramer(c, c)
				if _, err := fr.ReadFrame(); err != nil {
					processed <- err
					return
				}
				if err := fr.WriteSettings(); err != nil {
					processed <- err
					return
				}
				for {
					frame, err := fr.ReadFrame()
					if err != nil {
						processed <- err
						return
					}
					h, ok := frame.(*http2.HeadersFrame)
					if !ok {
						continue
					}
					var buf bytes.Buffer
					enc := hpack.NewEncoder(&buf)
					_ = enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
					_ = enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "application/grpc"})
					if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: h.StreamID, BlockFragment: buf.Bytes(), EndHeaders: true}); err != nil {
						processed <- err
						return
					}
					data := bytes.Repeat([]byte{0, 0, 0, 0, 0}, 300)
					if err := fr.WriteData(h.StreamID, false, data); err != nil {
						processed <- err
						return
					}
					if err := fr.WriteData(h.StreamID, false, data); err != nil {
						processed <- err
						return
					}
					buf.Reset()
					enc = hpack.NewEncoder(&buf)
					_ = enc.WriteField(hpack.HeaderField{Name: "grpc-status", Value: "0"})
					if err := fr.WriteHeaders(http2.HeadersFrameParam{StreamID: h.StreamID, BlockFragment: buf.Bytes(), EndHeaders: true, EndStream: true}); err != nil {
						processed <- err
						return
					}
					_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
					for {
						f, err := fr.ReadFrame()
						if err != nil {
							processed <- err
							return
						}
						if rst, ok := f.(*http2.RSTStreamFrame); ok && rst.StreamID == h.StreamID {
							processed <- nil
							<-done
							return
						}
					}
				}
			}()
			pool := &receiveTrackingPool{get: make(chan *[]byte, 8), put: make(chan *[]byte, 8)}
			cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), experimental.WithBufferPool(pool))
			if err != nil {
				t.Fatal(err)
			}
			defer cc.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := cc.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, receivePolicyMethod, grpc.PartialMessageReadTimeout(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-processed:
				if err != nil {
					t.Fatalf("waiting for trailers: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("client did not process trailers")
			}
			var buffers [2]*[]byte
			for i := range buffers {
				select {
				case buffers[i] = <-pool.get:
				case <-time.After(time.Second):
					t.Fatal("DATA buffer was not acquired")
				}
			}
			if mode == "last" {
				if err := stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); err != nil {
					t.Fatal(err)
				}
			}
			recvDone := make(chan struct{})
			if mode == "concurrent" {
				go func() { _ = stream.RecvMsg(&testpb.StreamingOutputCallResponse{}); close(recvDone) }()
			}
			cancel()
			if mode == "concurrent" {
				select {
				case <-recvDone:
				case <-time.After(time.Second):
					t.Fatal("concurrent receive did not return")
				}
			}
			returned := make(map[*[]byte]bool)
			for len(returned) < len(buffers) {
				select {
				case b := <-pool.put:
					returned[b] = true
				case <-time.After(2 * time.Second):
					t.Fatal("unread DATA buffers were not released")
				}
			}
			for _, b := range buffers {
				if !returned[b] {
					t.Fatal("wrong DATA buffer returned")
				}
			}
			// Keep the stream handle reachable while checking pool ownership.
			_ = stream
		})
	}
}
