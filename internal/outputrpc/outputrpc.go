package outputrpc

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

const (
	CodecName        = "fabric-json"
	ServiceName      = "fabric.worker.v1.WorkerOutputService"
	AppendOutputPath = "/" + ServiceName + "/AppendOutput"
)

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (jsonCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (jsonCodec) Name() string                    { return CodecName }

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

type AppendOutputRequest struct {
	JobID        string `json:"job_id"`
	AttemptID    string `json:"attempt_id"`
	FencingToken uint64 `json:"fencing_token"`
	Stream       string `json:"stream"` // "stdout" or "stderr"
	Data         []byte `json:"data"`
}

type AppendOutputResponse struct {
	Accepted bool `json:"accepted"`
}

type Server interface {
	AppendOutput(ctx context.Context, req *AppendOutputRequest) (*AppendOutputResponse, error)
}

type Client interface {
	AppendOutput(ctx context.Context, req *AppendOutputRequest, opts ...grpc.CallOption) (*AppendOutputResponse, error)
}

type clientImpl struct {
	cc grpc.ClientConnInterface
}

func NewClient(cc grpc.ClientConnInterface) Client {
	return &clientImpl{cc: cc}
}

func (c *clientImpl) AppendOutput(ctx context.Context, req *AppendOutputRequest, opts ...grpc.CallOption) (*AppendOutputResponse, error) {
	out := new(AppendOutputResponse)
	callOpts := make([]grpc.CallOption, 0, len(opts)+1)
	callOpts = append(callOpts, grpc.CallContentSubtype(CodecName))
	callOpts = append(callOpts, opts...)
	if err := c.cc.Invoke(ctx, AppendOutputPath, req, out, callOpts...); err != nil {
		return nil, err
	}
	return out, nil
}

func appendOutputHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(AppendOutputRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(Server).AppendOutput(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: AppendOutputPath,
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(Server).AppendOutput(ctx, req.(*AppendOutputRequest))
	}
	return interceptor(ctx, in, info, handler)
}

var serviceDesc = grpc.ServiceDesc{
	ServiceName: ServiceName,
	HandlerType: (*Server)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "AppendOutput",
			Handler:    appendOutputHandler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "fabric/worker/v1/output.json",
}

func RegisterServer(s grpc.ServiceRegistrar, srv Server) {
	s.RegisterService(&serviceDesc, srv)
}
