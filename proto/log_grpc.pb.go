package logproto

import (
	context "context"
	grpc "google.golang.org/grpc"
	codes "google.golang.org/grpc/codes"
	status "google.golang.org/grpc/status"
)

const (
	LogCollector_StreamLogs_FullMethodName = "/logproto.LogCollector/StreamLogs"
	LogCollector_SendLog_FullMethodName    = "/logproto.LogCollector/SendLog"
)

type LogCollectorClient interface {
	StreamLogs(ctx context.Context, opts ...grpc.CallOption) (LogCollector_StreamLogsClient, error)
	SendLog(ctx context.Context, in *LogEntry, opts ...grpc.CallOption) (*StreamLogResponse, error)
}

type logCollectorClient struct {
	cc grpc.ClientConnInterface
}

func NewLogCollectorClient(cc grpc.ClientConnInterface) LogCollectorClient {
	return &logCollectorClient{cc}
}

func (c *logCollectorClient) StreamLogs(ctx context.Context, opts ...grpc.CallOption) (LogCollector_StreamLogsClient, error) {
	stream, err := c.cc.NewStream(ctx, &LogCollector_ServiceDesc.Streams[0], LogCollector_StreamLogs_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	x := &logCollectorStreamLogsClient{stream}
	return x, nil
}

type LogCollector_StreamLogsClient interface {
	Send(*StreamLogRequest) error
	CloseAndRecv() (*StreamLogResponse, error)
	grpc.ClientStream
}

type logCollectorStreamLogsClient struct {
	grpc.ClientStream
}

func (x *logCollectorStreamLogsClient) Send(m *StreamLogRequest) error {
	return x.ClientStream.SendMsg(m)
}

func (x *logCollectorStreamLogsClient) CloseAndRecv() (*StreamLogResponse, error) {
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	m := new(StreamLogResponse)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *logCollectorClient) SendLog(ctx context.Context, in *LogEntry, opts ...grpc.CallOption) (*StreamLogResponse, error) {
	out := new(StreamLogResponse)
	err := c.cc.Invoke(ctx, LogCollector_SendLog_FullMethodName, in, out, opts...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

type LogCollectorServer interface {
	StreamLogs(LogCollector_StreamLogsServer) error
	SendLog(context.Context, *LogEntry) (*StreamLogResponse, error)
}

type UnimplementedLogCollectorServer struct {
}

func (UnimplementedLogCollectorServer) StreamLogs(LogCollector_StreamLogsServer) error {
	return status.Errorf(codes.Unimplemented, "method StreamLogs not implemented")
}
func (UnimplementedLogCollectorServer) SendLog(context.Context, *LogEntry) (*StreamLogResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method SendLog not implemented")
}

type UnsafeLogCollectorServer interface {
	mustEmbedUnimplementedLogCollectorServer()
}

type LogCollector_StreamLogsServer interface {
	SendAndClose(*StreamLogResponse) error
	Recv() (*StreamLogRequest, error)
	grpc.ServerStream
}

type logCollectorStreamLogsServer struct {
	grpc.ServerStream
}

func (x *logCollectorStreamLogsServer) SendAndClose(m *StreamLogResponse) error {
	return x.ServerStream.SendMsg(m)
}

func (x *logCollectorStreamLogsServer) Recv() (*StreamLogRequest, error) {
	m := new(StreamLogRequest)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func RegisterLogCollectorServer(s grpc.ServiceRegistrar, srv LogCollectorServer) {
	s.RegisterService(&LogCollector_ServiceDesc, srv)
}

func _LogCollector_StreamLogs_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(LogCollectorServer).StreamLogs(&logCollectorStreamLogsServer{stream})
}

func _LogCollector_SendLog_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(LogEntry)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(LogCollectorServer).SendLog(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: LogCollector_SendLog_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(LogCollectorServer).SendLog(ctx, req.(*LogEntry))
	}
	return interceptor(ctx, in, info, handler)
}

var LogCollector_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "logproto.LogCollector",
	HandlerType: (*LogCollectorServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "SendLog",
			Handler:    _LogCollector_SendLog_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "StreamLogs",
			Handler:       _LogCollector_StreamLogs_Handler,
			ClientStreams: true,
		},
	},
	Metadata: "log.proto",
}
