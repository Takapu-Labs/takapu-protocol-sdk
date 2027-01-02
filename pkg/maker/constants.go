package maker

import stream "github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal"

// APIKeyHeader carries the raw API key in WebSocket handshakes.
const APIKeyHeader = stream.APIKeyHeader

// DefaultMakerURL is used when MakerConfig.Connection.URL is empty.
const DefaultMakerURL = stream.DefaultMakerURL

const (
	Enabled  = stream.Enabled // zero value enables automatic reconnect
	Disabled = stream.Disabled
)

const (
	Connecting   = stream.Connecting
	Connected    = stream.Connected
	Reconnecting = stream.Reconnecting
	Stopped      = stream.Stopped
)

const (
	ConnectionChanged = stream.ConnectionChanged
	FrameRejected     = stream.FrameRejected
	// OracleAcked carries the relayer's answer to UpdatePrices or CancelPrices
	// in MakerEvent.OracleAck, matched by its Uuid and Seq. An empty Error means
	// the relayer accepted the request, not that the update has landed.
	OracleAcked = stream.OracleAcked
)

const (
	// NotSent means the frame failed before a network write was attempted.
	NotSent = stream.NotSent
	// Unknown means writing started; the server may have received the frame.
	Unknown = stream.Unknown
)
