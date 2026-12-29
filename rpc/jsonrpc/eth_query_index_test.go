// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/jsonrpc/mip16index"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func marshalQueryResp(t *testing.T, resp *QueryResponse) string {
	t.Helper()
	var buf bytes.Buffer
	s := jsonstream.New(&buf)
	require.NoError(t, resp.MarshalFastJSONTo(s))
	require.NoError(t, s.Flush())
	return buf.String()
}

func TestQueryMip16IndexParity(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	dir := t.TempDir()

	base := newBaseApiForTest(c.m)
	indexed := NewQueryAPI(base, c.m.DB, 0)
	eng, recovered, err := mip16index.Open(dir, 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	require.False(t, recovered)
	t.Cleanup(func() { _ = eng.Close() })

	indexed.idx = &mip16SharedIndex{
		engine: eng,
		stopCh: make(chan struct{}),
	}
	indexed.idx.syncOnce(indexed)

	lo, hi, ok := eng.IndexedRange()
	require.True(t, ok)
	require.Equal(t, uint64(1), lo)
	require.Equal(t, uint64(20), hi)

	sender := c.m.Address
	e0, e1 := c.emitters[0], c.emitters[1]
	t0, t1 := c.topics[0], c.topics[1]
	sel0 := hexutil.Bytes(t0[:4])

	type qcase struct {
		name string
		fn   func(*QueryAPIImpl, context.Context, json.RawMessage) (*QueryResponse, error)
		body map[string]any
	}
	cases := []qcase{
		{"tx_from", (*QueryAPIImpl).QueryTransactions, map[string]any{"filter": map[string]any{"from": sender}}},
		{"tx_to", (*QueryAPIImpl).QueryTransactions, map[string]any{"filter": map[string]any{"to": e0}}},
		{"tx_to_sel", (*QueryAPIImpl).QueryTransactions, map[string]any{"filter": map[string]any{"to": e0, "selector": sel0}}},
		{"tx_multi", (*QueryAPIImpl).QueryTransactions, map[string]any{"filter": map[string]any{"to": []common.Address{e0, e1}}}},
		{"log_addr", (*QueryAPIImpl).QueryLogs, map[string]any{"filter": map[string]any{"address": e0}}},
		{"log_t0", (*QueryAPIImpl).QueryLogs, map[string]any{"filter": map[string]any{"topics": []any{t0}}}},
		{"log_addr_t0", (*QueryAPIImpl).QueryLogs, map[string]any{"filter": map[string]any{"address": e0, "topics": []any{t0}}}},
		{"log_t0_t1", (*QueryAPIImpl).QueryLogs, map[string]any{"filter": map[string]any{"topics": []any{t0, t1}}}},
		{"trace_from", (*QueryAPIImpl).QueryTraces, map[string]any{"filter": map[string]any{"from": sender}}},
		{"trace_to", (*QueryAPIImpl).QueryTraces, map[string]any{"filter": map[string]any{"to": e0}}},
		{"trace_to_sel", (*QueryAPIImpl).QueryTraces, map[string]any{"filter": map[string]any{"to": e0, "selector": sel0}}},
		{"xfer_from", (*QueryAPIImpl).QueryTransfers, map[string]any{"filter": map[string]any{"from": sender}}},
		{"xfer_to", (*QueryAPIImpl).QueryTransfers, map[string]any{"filter": map[string]any{"to": e0}}},
	}

	for _, tc := range cases {
		for _, desc := range []bool{false, true} {
			body := map[string]any{
				"fromBlock": "0x1",
				"toBlock":   "0x14",
				"filter":    tc.body["filter"],
			}
			if desc {
				body["fromBlock"] = "0x14"
				body["toBlock"] = "0x1"
				body["order"] = "desc"
			}
			raw, err := json.Marshal(body)
			require.NoError(t, err)

			want, err := tc.fn(c.query, c.m.Ctx, raw)
			require.NoError(t, err, "%s desc=%v native", tc.name, desc)
			got, err := tc.fn(indexed, c.m.Ctx, raw)
			require.NoError(t, err, "%s desc=%v indexed", tc.name, desc)
			require.Equal(t, marshalQueryResp(t, want), marshalQueryResp(t, got), "%s desc=%v", tc.name, desc)
		}
	}
}

func TestQueryMip16IndexRetainedRange(t *testing.T) {
	t.Parallel()
	c := newQueryChain(t)
	c.query._pruneMode.Store(&prune.Mode{
		Initialised: true, Blocks: prune.Distance(5), History: prune.Distance(2), Receipts: prune.Distance(2),
	})
	eng, _, err := mip16index.Open(t.TempDir(), 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = eng.Close() })
	idx := &mip16SharedIndex{engine: eng}
	idx.syncOnce(c.query)
	lo, hi, ok := eng.IndexedRange()
	require.True(t, ok)
	require.Equal(t, uint64(18), lo)
	require.Equal(t, uint64(20), hi)
}

func TestQueryMip16IndexCreateSelectorParity(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	alloc := types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.AllProtocolChanges, Alloc: alloc}), execmoduletester.WithKey(key))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gasPrice := uint256.NewInt(100 * common.GWei)
	// Minimal initcode (>4 bytes): PUSH1 0x00 PUSH1 0x00 RETURN (returns empty runtime code).
	initCode := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}
	deployed := types.CreateAddress(sender, 0)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		txn, signErr := types.SignTx(types.NewContractCreation(0, uint256.NewInt(0), 2_000_000, gasPrice, initCode), *signer, key)
		require.NoError(t, signErr)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	base := newBaseApiForTest(m)
	native := NewQueryAPI(base, m.DB, 0)
	indexed := NewQueryAPI(base, m.DB, 0)
	eng, _, err := mip16index.Open(t.TempDir(), 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = eng.Close() })
	indexed.idx = &mip16SharedIndex{engine: eng, stopCh: make(chan struct{})}
	indexed.idx.syncOnce(indexed)

	raw, err := json.Marshal(map[string]any{
		"fromBlock": "0x1",
		"toBlock":   "0x1",
		"filter": map[string]any{
			"to":       deployed,
			"selector": hexutil.Bytes(initCode[:4]),
		},
	})
	require.NoError(t, err)

	txRaw, err := json.Marshal(map[string]any{"fromBlock": "0x1", "toBlock": "0x1"})
	require.NoError(t, err)
	allTxs, err := native.QueryTransactions(m.Ctx, txRaw)
	require.NoError(t, err)
	allRaw, err := json.Marshal(map[string]any{"fromBlock": "0x1", "toBlock": "0x1", "filter": map[string]any{"includeReverted": true}})
	require.NoError(t, err)
	allTraces, err := native.QueryTraces(m.Ctx, allRaw)
	require.NoError(t, err)
	require.Len(t, wire(t, allTraces).Data["traces"], 1, "txs=%s traces=%s deployed=%s", marshalQueryResp(t, allTxs), marshalQueryResp(t, allTraces), deployed.Hex())

	want, err := native.QueryTraces(m.Ctx, raw)
	require.NoError(t, err)
	got, err := indexed.QueryTraces(m.Ctx, raw)
	require.NoError(t, err)
	require.Equal(t, marshalQueryResp(t, want), marshalQueryResp(t, got))
	require.Len(t, wire(t, got).Data["traces"], 1, "unfiltered=%s", marshalQueryResp(t, allTraces))
}

func TestQueryMip16IndexUncachedSenderParity(t *testing.T) {
	t.Parallel()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	recipient := common.HexToAddress("0x000000000000000000000000000000000000beef")
	alloc := types.GenesisAlloc{sender: {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)}}
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(&types.Genesis{Config: chain.AllProtocolChanges, Alloc: alloc}), execmoduletester.WithKey(key))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	gasPrice := uint256.NewInt(100 * common.GWei)
	pack, err := m.GenerateChain(1, func(_ int, b *blockgen.BlockGen) {
		txn, signErr := types.SignTx(types.NewTransaction(0, recipient, uint256.NewInt(12345), 21_000, gasPrice, nil), *signer, key)
		require.NoError(t, signErr)
		b.AddTx(txn)
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))

	base := newBaseApiForTest(m)
	native := NewQueryAPI(base, m.DB, 0)
	indexed := NewQueryAPI(base, m.DB, 0)
	eng, _, err := mip16index.Open(t.TempDir(), 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = eng.Close() })
	indexed.idx = &mip16SharedIndex{engine: eng, stopCh: make(chan struct{})}

	// Re-decode the block's transaction so its cached sender is EMPTY (GetSender() == (_, false)).
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	blk, err := indexed.queryBlock(m.Ctx, tx, 1)
	require.NoError(t, err)
	var rawTx bytes.Buffer
	require.NoError(t, blk.Transactions()[0].MarshalBinary(&rawTx))
	uncachedTx, err := types.DecodeTransaction(rawTx.Bytes())
	require.NoError(t, err)
	_, hasCached := uncachedTx.GetSender()
	require.False(t, hasCached, "expected uncached sender before indexing")
	uncachedBlk := types.NewBlockFromNetwork(blk.Header(), &types.Body{Transactions: types.Transactions{uncachedTx}}, nil)
	require.Equal(t, blk.Hash(), uncachedBlk.Hash(), "test block must preserve canonical header hash")

	// Pass traceConfig == nil so tracing cannot populate txn's cached sender as a side effect before
	// buildErigonBlockEvent extracts the sender; reverting the explicit txn.Sender(*signer) fix
	// will immediately fail this test by indexing the zero address instead of sender.
	ev, ok := buildErigonBlockEvent(m.Ctx, tx, indexed, m.ChainConfig, nil, 1, uncachedBlk)
	require.True(t, ok)
	require.NoError(t, eng.PushBlock(ev))

	// Directly assert the index itself contains the recovered sender and NOT zero address.
	getHash := func(n uint64) ([32]byte, bool) {
		h, herr := indexed.header(m.Ctx, tx, n)
		if herr != nil || h == nil {
			return [32]byte{}, false
		}
		return [32]byte(h.Hash()), true
	}
	realCands, realOk := eng.QueryCandidatesChecked([][]uint64{{mip16index.HashTagAddr(mip16index.TagTxFrom, [20]byte(sender))}}, 0, 1, false, false, getHash)
	require.True(t, realOk)
	require.Equal(t, []mip16index.BlockTx{{BlockNum: 1, TxIndex: 0}}, realCands)
	zeroCands, zeroOk := eng.QueryCandidatesChecked([][]uint64{{mip16index.HashTagAddr(mip16index.TagTxFrom, [20]byte{})}}, 0, 1, false, false, getHash)
	require.True(t, zeroOk)
	require.Empty(t, zeroCands)

	// Query by real sender MUST match native scan (1 tx); zero address MUST return 0 txs.
	rawReal, err := json.Marshal(map[string]any{"fromBlock": "0x0", "toBlock": "0x1", "filter": map[string]any{"from": sender}})
	require.NoError(t, err)
	want, err := native.QueryTransactions(m.Ctx, rawReal)
	require.NoError(t, err)
	got, err := indexed.QueryTransactions(m.Ctx, rawReal)
	require.NoError(t, err)
	require.Equal(t, marshalQueryResp(t, want), marshalQueryResp(t, got))
	require.Len(t, wire(t, got).Data["transactions"], 1)

	rawZero, err := json.Marshal(map[string]any{"fromBlock": "0x0", "toBlock": "0x1", "filter": map[string]any{"from": common.Address{}}})
	require.NoError(t, err)
	gotZero, err := indexed.QueryTransactions(m.Ctx, rawZero)
	require.NoError(t, err)
	require.Empty(t, wire(t, gotZero).Data["transactions"])

	// Negative control: an index with matching canonical hash but empty postings MUST return 0 txs
	// (proving QueryTransactions actually used the index rather than falling back to native scan).
	engEmpty, _, err := mip16index.Open(t.TempDir(), 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = engEmpty.Close() })
	evEmpty := ev
	evEmpty.Postings = nil
	require.NoError(t, engEmpty.PushBlock(evEmpty))
	indexedEmpty := NewQueryAPI(base, m.DB, 0)
	indexedEmpty.idx = &mip16SharedIndex{engine: engEmpty, stopCh: make(chan struct{})}
	gotEmpty, err := indexedEmpty.QueryTransactions(m.Ctx, rawReal)
	require.NoError(t, err)
	require.Empty(t, wire(t, gotEmpty).Data["transactions"], "indexed path must not silently fall back when index covers range")
}

func TestQueryMip16StreamEmptyTrailingBatch(t *testing.T) {
	t.Parallel()
	eng, _, err := mip16index.Open(t.TempDir(), 1, mip16index.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = eng.Close() })

	key := mip16index.HashTagAddr(mip16index.TagTxFrom, [20]byte{0xde, 0xad})
	hashes := make(map[uint64][32]byte, 80)
	var prev [32]byte
	for b := uint64(1); b <= 80; b++ {
		var h [32]byte
		h[0] = byte(b)
		h[1] = byte(b >> 8)
		h[31] = 0x5a
		hashes[b] = h
		var posts []mip16index.Posting
		if b <= mip16CandidateBatchBlocks {
			posts = []mip16index.Posting{{H42: key, TxIdx: 0}}
		}
		require.NoError(t, eng.PushBlock(mip16index.BlockEvent{
			BlockNum:   b,
			BlockHash:  h,
			ParentHash: prev,
			TxCount:    1,
			Postings:   posts,
		}))
		prev = h
	}
	getHash := func(n uint64) ([32]byte, bool) {
		h, ok := hashes[n]
		return h, ok
	}
	plan := func(flags uint32, _ bool) ([][]uint64, bool) {
		return [][]uint64{{key}}, true
	}
	// 1. Multi-batch stream with 65 matches must stop at 64 blocks with hasMore=true.
	cands, lastBlk, hasMore, ok := eng.QueryCandidatesBatchPlanChecked(plan, 1, 80, false, false, 63, getHash)
	require.True(t, ok)
	require.Len(t, cands, 63)
	require.Equal(t, uint64(63), lastBlk)
	require.True(t, hasMore)

	// 2. When the remaining range after a batch boundary contains zero matches (e.g. a trailing
	// empty segment or live tail), HasNext() MUST return false and never yield phantom txNum 0.
	api := &QueryAPIImpl{idx: &mip16SharedIndex{engine: eng}}
	st := &mip16TxNumStream{
		api:     api,
		plan:    plan,
		curLo:   mip16CandidateBatchBlocks + 1,
		curHi:   80,
		desc:    false,
		getHash: getHash,
		buf:     nil,
		hasMore: true,
	}
	require.False(t, st.HasNext())
}
