package configuration

import (
	"google.golang.org/grpc/keepalive"
)

type GrpcConfig struct {
	Port                       int
	KeepaliveParams            keepalive.ServerParameters
	KeepaliveEnforcementPolicy keepalive.EnforcementPolicy
	Tls                        TlsConfig
	ServerOptions              ServerOptionsConfig
}

// ServerOptionsConfig holds optional gRPC server settings.
// Any field left at its zero value falls back to the gRPC default.
type ServerOptionsConfig struct {
	// MaxReceiveMessageSizeBytes is the maximum message size in bytes the server can receive.
	MaxReceiveMessageSizeBytes int
	// MaxSendMessageSizeBytes is the maximum message size in bytes the server can send.
	MaxSendMessageSizeBytes int
}

type TlsConfig struct {
	Enabled  bool
	KeyPath  string
	CertPath string
}
