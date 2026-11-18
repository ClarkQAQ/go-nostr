package pebbledb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"fiatjaf.com/nostr"
	"github.com/cespare/xxhash/v2"
	"github.com/cockroachdb/pebble/v2"
)

const membershipBytes = 8 << 20
const membershipInterval = 512 << 10
const membershipVersion = "IDG1"

type idMembership struct {
	bits          []byte
	base, covered uint64
	marked        bool
}

func membershipDigest(id nostr.ID) uint64 { return xxhash.Sum64(id[:]) }

// The low 17 bits select a single cache line. The following five disjoint
// nine-bit fields each select one of its 512 bits.
func (m *idMembership) maybe(digest uint64) bool {
	start := int(digest&((membershipBytes/64)-1)) * 64
	block := m.bits[start : start+64]
	for digest, i := digest>>17, 0; i < 5; i, digest = i+1, digest>>9 {
		if block[(digest>>3)&63]&(1<<(digest&7)) == 0 {
			return false
		}
	}
	return true
}

func (m *idMembership) add(digest uint64) {
	start := int(digest&((membershipBytes/64)-1)) * 64
	block := m.bits[start : start+64]
	for digest, i := digest>>17, 0; i < 5; i, digest = i+1, digest>>9 {
		block[(digest>>3)&63] |= 1 << (digest & 7)
	}
}

var membershipChecksum = crc32.MakeTable(crc32.Castagnoli)

func setMembershipCheckpoint(b *pebble.Batch, rev uint64, bits []byte) error {
	op := b.SetDeferred(1, 16+len(bits))
	op.Key[0] = 'F'
	copy(op.Value, membershipVersion)
	binary.BigEndian.PutUint64(op.Value[4:], rev)
	end := 12 + len(bits)
	copy(op.Value[12:end], bits)
	binary.BigEndian.PutUint32(op.Value[end:], crc32.Checksum(op.Value[:end], membershipChecksum))
	return op.Finish()
}

func (m *idMembership) prepare(b *pebble.Batch, revision uint64, journal []byte) error {
	if len(journal) == 0 {
		return nil
	}
	if revision-m.base >= membershipInterval {
		if err := setMembershipCheckpoint(b, revision, m.bits); err != nil {
			return err
		}
		return b.DeleteRange([]byte{'F', 0}, []byte{'G'}, nil)
	}
	if !m.marked {
		if err := setMembershipCheckpoint(b, 0, nil); err != nil {
			return err
		}
	}
	return b.Set(binary.BigEndian.AppendUint64([]byte{'F'}, revision), journal, nil)
}

func (m *idMembership) committed(revision uint64) {
	m.marked = true
	m.covered = revision
	if revision-m.base >= membershipInterval {
		m.base = revision
	}
}

func (s *PebbleStore) recoverMembership() error {
	s.membership = idMembership{}
	var revision uint64
	r, c, err := s.db.Get([]byte{pfxRevision})
	if err == nil {
		valid := len(r) == 8
		if valid {
			revision = binary.BigEndian.Uint64(r)
		}
		if err := c.Close(); err != nil {
			return err
		}
		if !valid {
			return nil
		}
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return err
	}
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{'F'}, UpperBound: []byte{'G'}})
	if err != nil {
		return err
	}
	defer it.Close()
	if !it.First() {
		if err := it.Error(); err != nil {
			return err
		}
		if revision == 0 {
			// An old or incomplete DB must never be mistaken for a fresh one.
			loc, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte{pfxLocator}, UpperBound: []byte{pfxLocator + 1}})
			if err != nil {
				return err
			}
			empty := !loc.First()
			err = errors.Join(loc.Error(), loc.Close())
			if err != nil {
				return err
			}
			if empty {
				s.membership.bits = make([]byte, membershipBytes)
			}
		}
		return nil
	}
	if !bytes.Equal(it.Key(), []byte{'F'}) {
		return nil
	}
	v, err := it.ValueAndErr()
	if err != nil {
		return err
	}
	if (len(v) != 16 && len(v) != membershipBytes+16) || string(v[:4]) != membershipVersion {
		return nil
	}
	end := len(v) - 4
	if crc32.Checksum(v[:end], membershipChecksum) != binary.BigEndian.Uint32(v[end:]) {
		return nil
	}
	base := binary.BigEndian.Uint64(v[4:])
	if (len(v) == 16 && base != 0) || base > revision || revision-base >= membershipInterval {
		return nil
	}
	m := idMembership{bits: make([]byte, membershipBytes), base: base, covered: base, marked: true}
	copy(m.bits, v[12:end])
	for ok := it.Next(); ok; ok = it.Next() {
		k := it.Key()
		if len(k) != 9 {
			return nil
		}
		last := binary.BigEndian.Uint64(k[1:])
		if last <= m.covered || last > revision {
			return nil
		}
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if len(v)%8 != 0 || uint64(len(v)/8) != last-m.covered {
			return nil
		}
		for len(v) > 0 {
			m.add(binary.BigEndian.Uint64(v))
			v = v[8:]
		}
		m.covered = last
	}
	if err := it.Error(); err != nil {
		return err
	}
	if m.covered == revision {
		s.membership = m
	}
	return nil
}
