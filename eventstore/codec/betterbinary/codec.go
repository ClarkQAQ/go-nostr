package betterbinary

import (
	"encoding/binary"
	"fmt"
	"math"

	"fiatjaf.com/nostr"
)

const (
	MaxKind         = math.MaxUint64
	MaxCreatedAt    = math.MaxUint64
	MaxContentSize  = math.MaxUint16
	MaxTagCount     = math.MaxUint16
	MaxTagItemCount = math.MaxUint8
	MaxTagItemSize  = math.MaxUint16
)

func Measure(evt nostr.Event) int {
	n := 145 // static base (1 + 8 + 8 + 32 + 32 + 64)

	n += 2 + // tag section length
		2 + // number of tags
		len(evt.Tags)*3 // each tag offset + each tag item count
	for _, tag := range evt.Tags {
		n += len(tag) * 2 // item length for each item in this tag
		for _, item := range tag {
			n += len(item) // actual tag item
		}
	}

	// content length and actual content
	n += 2 + len(evt.Content)

	return n
}

func Marshal(evt nostr.Event, buf []byte) error {
	buf[0] = 0

	binary.LittleEndian.PutUint64(buf[1:9], uint64(evt.Kind))
	binary.LittleEndian.PutUint64(buf[9:17], uint64(evt.CreatedAt))

	copy(buf[17:49], evt.ID[:])
	copy(buf[49:81], evt.PubKey[:])
	copy(buf[81:145], evt.Sig[:])

	tagBase := 145
	// buf[145:147] (tagsSectionLength) will be set later when we know the absolute size of the tags section

	ntags := len(evt.Tags)
	if ntags > MaxTagCount {
		return fmt.Errorf("can't encode too many tags: %d, max is %d", ntags, uint16(MaxTagCount))
	}
	binary.LittleEndian.PutUint16(buf[147:149], uint16(ntags))

	tagOffset := 2 + 2 + ntags*2
	for t, tag := range evt.Tags {
		binary.LittleEndian.PutUint16(buf[tagBase+2+2+t*2:], uint16(tagOffset))

		itemCount := len(tag)
		if itemCount > MaxTagItemCount {
			return fmt.Errorf("can't encode a tag with so many items: %d, max is %d", itemCount, uint8(MaxTagItemCount))
		}
		buf[tagBase+tagOffset] = uint8(itemCount)

		itemOffset := 1
		for _, item := range tag {
			itemSize := len(item)
			if itemSize > MaxTagItemSize {
				return fmt.Errorf("tag item is too large: %d, max is %d", itemSize, uint16(MaxTagItemSize))
			}

			binary.LittleEndian.PutUint16(buf[tagBase+tagOffset+itemOffset:], uint16(itemSize))
			copy(buf[tagBase+tagOffset+itemOffset+2:], []byte(item))
			itemOffset += 2 + len(item)
		}
		tagOffset += itemOffset
	}

	tagsSectionLength := tagOffset
	binary.LittleEndian.PutUint16(buf[tagBase:], uint16(tagsSectionLength))

	// content
	if contentLength := len(evt.Content); contentLength > MaxContentSize {
		return fmt.Errorf("content is too large: %d, max is %d", contentLength, uint16(MaxContentSize))
	} else {
		binary.LittleEndian.PutUint16(buf[tagBase+tagsSectionLength:], uint16(contentLength))
	}
	copy(buf[tagBase+tagsSectionLength+2:], []byte(evt.Content))

	return nil
}

func Unmarshal(data []byte, evt *nostr.Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("failed to decode binary: %v", r)
		}
	}()

	evt.Kind = nostr.Kind(binary.LittleEndian.Uint64(data[1:9]))
	evt.CreatedAt = nostr.Timestamp(binary.LittleEndian.Uint64(data[9:17]))
	evt.ID = nostr.ID(data[17:49])
	evt.PubKey = nostr.PubKey(data[49:81])
	evt.Sig = [64]byte(data[81:145])

	const tagbase = 145
	ntags := binary.LittleEndian.Uint16(data[tagbase+2:])
	evt.Tags = make(nostr.Tags, ntags)
	// Offsets in the jump table are only 16 bits. The tags themselves are
	// contiguous, even when a single tag crosses multiple 64 KiB boundaries.
	curr := tagbase + 4 + 2*int(ntags)
	for t := range evt.Tags {
		nitems := int(data[curr])
		curr++
		tag := make(nostr.Tag, nitems)

		for i := range tag {
			length := int(binary.LittleEndian.Uint16(data[curr:]))
			tag[i] = string(data[curr+2 : curr+2+length])
			curr += 2 + length
		}
		evt.Tags[t] = tag
	}

	contentLength := int(binary.LittleEndian.Uint16(data[curr:]))
	evt.Content = string(data[curr+2 : curr+2+contentLength])

	return err
}
