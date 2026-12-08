package topology

import (
	"encoding/binary"
	"encoding/json"
	"io"
)

// Cluster wire protocol.
//
// Every frame is a 4-byte little-endian unsigned length prefix followed by a
// JSON-encoded ClusterFrame. The framing convention matches the one used by
// network/tcp (see subpackage.go); the payload is JSON so the control plane is
// human-inspectable and the sample can be driven with any language. Forwarded
// game payloads are opaque bytes (base64 inside JSON).
//
// The protocol carries explicit fencing tokens (NodeID + Epoch) on every
// binding and forward, which is what makes old-connection residual messages
// unable to reach a new session even under id reuse.

const clusterMaxFrameSize = 64 * 1024 * 1024 // 64 MiB

// Frame type constants.
const (
	FrameRegisterNode     = "register_node"      // node -> master
	FrameRegisterNodeRet  = "register_node_ret"  // master -> node
	FrameRegisterNames    = "register_names"     // node -> master
	FrameRegisterNamesRet = "register_names_ret" // master -> node
	FrameLookupName       = "lookup_name"        // node -> master
	FrameLookupNameRet    = "lookup_name_ret"    // master -> node
	FrameNameAdd          = "name_add"           // master -> all nodes (broadcast)
	FrameNameDeleted      = "name_deleted"       // master -> all nodes (broadcast)
	FrameForward          = "forward"            // node -> master -> target node
	FrameForwardRejected  = "forward_rejected"   // master -> sender
	FramePing             = "ping"
	FramePong             = "pong"
	FrameExit             = "exit" // master -> node: graceful shutdown
	FrameError            = "error"
)

// ClusterFrame is the single envelope for all cluster control/data messages.
// Only the fields relevant to Frame.Type are populated.
type ClusterFrame struct {
	Type   string `json:"type"`
	ReqID  uint64 `json:"req_id,omitempty"`
	OK     bool   `json:"ok,omitempty"`
	Reason string `json:"reason,omitempty"`

	// Node registration / session identity.
	NodeName string `json:"node_name,omitempty"`
	ConnID   uint64 `json:"conn_id,omitempty"`
	NodeID   uint64 `json:"node_id,omitempty"`
	Epoch    uint64 `json:"epoch,omitempty"`
	Addr     string `json:"addr,omitempty"`

	// Name registration / lookup.
	Names    []NameSpec    `json:"names,omitempty"`
	Binding  *NameBinding  `json:"binding,omitempty"`
	Bindings []NameBinding `json:"bindings,omitempty"`
	Removed  []NameBinding `json:"removed,omitempty"`
	Name     string        `json:"name,omitempty"`
	Found    bool          `json:"found,omitempty"`

	// Forwarding envelope.
	DstNodeID   uint64 `json:"dst_node_id,omitempty"`
	DstEpoch    uint64 `json:"dst_epoch,omitempty"`
	DstSvcID    uint64 `json:"dst_svc_id,omitempty"`
	SrcNodeName string `json:"src_node_name,omitempty"`
	SrcNodeID   uint64 `json:"src_node_id,omitempty"`
	SrcEpoch    uint64 `json:"src_epoch,omitempty"`
	SrcSvcID    uint64 `json:"src_svc_id,omitempty"`
	Payload     []byte `json:"payload,omitempty"`
}

// encodeClusterFrame marshals f into one length-prefixed frame byte slice.
// Encoding once and reusing the bytes across a broadcast fan-out avoids
// re-marshaling the same frame for every connection.
func encodeClusterFrame(f *ClusterFrame) ([]byte, error) {
	payload, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	if len(payload) > clusterMaxFrameSize {
		return nil, errFrameTooLarge
	}
	buf := make([]byte, 4+len(payload))
	binary.LittleEndian.PutUint32(buf[:4], uint32(len(payload)))
	copy(buf[4:], payload)
	return buf, nil
}

// writeClusterFrame marshals f and writes one length-prefixed frame to w.
// Callers must serialize concurrent writes to the same writer (the connection
// write mutex does this).
func writeClusterFrame(w io.Writer, f *ClusterFrame) error {
	buf, err := encodeClusterFrame(f)
	if err != nil {
		return err
	}
	_, err = writeFull(w, buf)
	return err
}

// readClusterFrame reads one length-prefixed frame from r.
func readClusterFrame(r io.Reader) (*ClusterFrame, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(header[:])
	if n == 0 || n > clusterMaxFrameSize {
		return nil, ErrBadFrameLength
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	f := &ClusterFrame{}
	if err := json.Unmarshal(payload, f); err != nil {
		return nil, err
	}
	return f, nil
}

func writeFull(w io.Writer, b []byte) (int, error) {
	total := 0
	for len(b) > 0 {
		n, err := w.Write(b)
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
		b = b[n:]
	}
	return total, nil
}

type frameError string

func (e frameError) Error() string { return string(e) }

const (
	errFrameTooLarge  = frameError("topology: cluster frame too large")
	ErrBadFrameLength = frameError("topology: bad cluster frame length")
)
