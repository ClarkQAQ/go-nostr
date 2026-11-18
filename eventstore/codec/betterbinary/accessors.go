package betterbinary

import (
	"encoding/binary"
	"errors"

	"fiatjaf.com/nostr"
)

func GetKind(evtb []byte) nostr.Kind {
	return nostr.Kind(binary.LittleEndian.Uint64(evtb[1:9]))
}

func GetID(evtb []byte) nostr.ID {
	return nostr.ID(evtb[17:49])
}

func GetPubKey(evtb []byte) nostr.PubKey {
	return nostr.PubKey(evtb[49:81])
}

func GetCreatedAt(evtb []byte) nostr.Timestamp {
	return nostr.Timestamp(binary.LittleEndian.Uint64(evtb[9:17]))
}

// ContentBytes returns the inline body, borrowing the supplied record.
// The format records the total tag-section length modulo 2^16.
// The inline content is at most 65,535 bytes, so its length is uniquely
// determined even when the combined tag data spans several 64 KiB intervals.
func ContentBytes(record []byte) ([]byte, error) {
	const tagBase = 145
	if len(record) < tagBase+6 {
		return nil, errors.New("betterbinary: truncated event tags")
	}
	tagBytes := int(binary.LittleEndian.Uint16(record[tagBase:]))
	n := int(uint16(len(record) - tagBase - 2 - tagBytes))
	end := len(record) - n - 2
	tags := int(binary.LittleEndian.Uint16(record[tagBase+2:]))
	if end < tagBase+4+2*tags || int(binary.LittleEndian.Uint16(record[end:])) != n {
		return nil, errors.New("betterbinary: invalid content length")
	}
	return record[end+2:], nil
}
