package ingress

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"

	"connectrpc.com/connect"

	nexusv1 "github.com/TrueOpen/nexus/gen/trueopen/nexus/v1"
	"github.com/TrueOpen/nexus/gen/trueopen/nexus/v1/nexusv1connect"
	"github.com/TrueOpen/nexus/internal/checksender"
)

// OpenTaskLocally sends an order of this process through the intake of the network's users. The
// order, its signatures and its funds are judged as theirs are; only the API key and the IP
// whitelist, which are about the connection, do not apply. chunkBytes is the task data chunk size.
// The Server must have started.
func (s *Server) OpenTaskLocally(ctx context.Context, header *nexusv1.OpenTaskHeader, input []byte, chunkBytes int) (*nexusv1.OpenTaskResponse, error) {
	handler := s.local.Load()
	if handler == nil || chunkBytes <= 0 {
		return nil, errors.New("ingress has not started")
	}
	client := nexusv1connect.NewIngressAPIClient(localTransport{*handler}, "http://local")
	stream := client.OpenTask(ctx)
	// A failed Send means that the answer is there already; CloseAndReceive returns it.
	err := stream.Send(&nexusv1.OpenTaskRequest{Frame: &nexusv1.OpenTaskRequest_Header{Header: header}})
	for start := 0; err == nil && start < len(input); start += chunkBytes {
		err = stream.Send(&nexusv1.OpenTaskRequest{Frame: &nexusv1.OpenTaskRequest_Chunk{Chunk: input[start:min(start+chunkBytes, len(input))]}})
	}
	response, answer := stream.CloseAndReceive()
	if answer != nil {
		return nil, answer
	}
	if err != nil {
		return nil, err
	}
	return response.Msg, nil
}

func (s *Server) setLocal(service nexusv1connect.IngressAPIHandler) {
	options := []connect.HandlerOption{connect.WithInterceptors(loggingInterceptor(s.log))}
	if s.taskDataReadMaxBytes > 0 {
		options = append(options, connect.WithReadMaxBytes(s.taskDataReadMaxBytes))
	}
	_, handler := nexusv1connect.NewIngressAPIHandler(service, options...)
	s.local.Store(&handler)
}

// localTransport answers a request with a handler of this process, once it has ended.
type localTransport struct{ handler http.Handler }

func (t localTransport) Do(r *http.Request) (response *http.Response, err error) {
	// net/http ends only the request of a handler that panics. Here nothing else would.
	defer func() {
		if p := recover(); p != nil {
			if r.Body != nil {
				_ = r.Body.Close()
			}
			response, err = nil, fmt.Errorf("%w: %v\n%s", checksender.ErrPanic, p, debug.Stack())
		}
	}()
	served := r.Clone(r.Context())
	if served.Body == nil {
		served.Body = http.NoBody
	}
	served.RequestURI, served.RemoteAddr = r.URL.RequestURI(), "local"
	w := &localResponse{header: http.Header{}}
	t.handler.ServeHTTP(w, served)
	_ = served.Body.Close() // unblocks a client that still sends
	w.WriteHeader(http.StatusOK)
	return &http.Response{
		StatusCode: w.status, Status: http.StatusText(w.status), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: w.header, Body: io.NopCloser(&w.body), ContentLength: int64(w.body.Len()), Request: r,
	}, nil
}

type localResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (w *localResponse) Header() http.Header { return w.header }

func (w *localResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *localResponse) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.body.Write(p)
}
