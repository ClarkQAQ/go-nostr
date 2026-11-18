//go:build !libsecp256k1

package nostr

import (
	"sync"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
)

// Verify checks if the event signature is valid for the given event.
// It won't look at the ID field, instead it will recompute the id from the entire event body.
// Returns true if the signature is valid, false otherwise.
func (evt Event) VerifySignature() bool {
	pubkey, ok := pubkeyCache.get(evt.PubKey)
	if !ok {
		// Decompressing the author key costs ~6.7µs, roughly 8% of a
		// verification, and relays see the same authors over and over.
		var err error
		pubkey, err = schnorr.ParsePubKey(evt.PubKey[:])
		if err != nil {
			return false
		}
		pubkeyCache.put(evt.PubKey, pubkey)
	}

	// read signature
	var r btcec.FieldVal
	if overflow := r.SetByteSlice(evt.Sig[0:32]); overflow {
		return false
	}
	var s btcec.ModNScalar
	s.SetByteSlice(evt.Sig[32:64])
	sig := schnorr.NewSignature(&r, &s)

	// check signature
	evt.SetID()
	return sig.Verify(evt.ID[:], pubkey)
}

// pubkeyCache memoizes decompressed public keys. Decompression is a pure
// function of the x-only key, so a hit is always equivalent to reparsing.
// The cache is sharded by the first key byte (already uniform for a curve
// point) and evicts half a shard at a time, which needs no LRU bookkeeping
// but still bounds memory.
var pubkeyCache = newPubkeyMemo(64, 128)

type pubkeyMemo struct {
	shards []pubkeyCacheShard
	limit  int
}

type pubkeyCacheShard struct {
	mu sync.RWMutex
	m  map[PubKey]*btcec.PublicKey
}

func newPubkeyMemo(numShards, perShard int) *pubkeyMemo {
	c := &pubkeyMemo{
		shards: make([]pubkeyCacheShard, numShards),
		limit:  perShard,
	}
	for i := range c.shards {
		c.shards[i].m = make(map[PubKey]*btcec.PublicKey, perShard)
	}
	return c
}

func (c *pubkeyMemo) shard(pk PubKey) *pubkeyCacheShard {
	return &c.shards[int(pk[0])%len(c.shards)]
}

func (c *pubkeyMemo) get(pk PubKey) (*btcec.PublicKey, bool) {
	sh := c.shard(pk)
	sh.mu.RLock()
	pubkey, ok := sh.m[pk]
	sh.mu.RUnlock()
	return pubkey, ok
}

func (c *pubkeyMemo) put(pk PubKey, pubkey *btcec.PublicKey) {
	sh := c.shard(pk)
	sh.mu.Lock()
	if len(sh.m) >= c.limit {
		for k := range sh.m {
			delete(sh.m, k)
			if len(sh.m) <= c.limit/2 {
				break
			}
		}
	}
	sh.m[pk] = pubkey
	sh.mu.Unlock()
}

// Sign signs an event with a given privateKey.
//
// It sets the event's ID, PubKey, and Sig fields.
//
// Returns an error if the private key is invalid or if signing fails.
func (evt *Event) Sign(secretKey [32]byte) error {
	if evt.Tags == nil {
		evt.Tags = make(Tags, 0)
	}

	sk, pk := btcec.PrivKeyFromBytes(secretKey[:])
	pkBytes := pk.SerializeCompressed()[1:]
	evt.PubKey = PubKey(pkBytes)

	evt.SetID()
	sig, err := schnorr.Sign(sk, evt.ID[:], schnorr.FastSign())
	if err != nil {
		return err
	}

	sigb := sig.Serialize()
	evt.Sig = [64]byte(sigb)

	return nil
}
