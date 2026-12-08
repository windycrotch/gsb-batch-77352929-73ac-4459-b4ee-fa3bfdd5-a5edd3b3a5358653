package types

type MessageType string

const (
	Text  MessageType = "text"
	Photo MessageType = "photo"
	File  MessageType = "file"
)

// Valid reports whether t is one of the supported message types.
func (t MessageType) Valid() bool {
	switch t {
	case Text, Photo, File:
		return true
	default:
		return false
	}
}
