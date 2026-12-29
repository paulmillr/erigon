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
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing/tracers/config"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonrpc/mip16index"
	"github.com/erigontech/erigon/rpc/jsonrpc/receipts"
	"github.com/erigontech/erigon/rpc/rpchelper"
	"github.com/erigontech/erigon/rpc/transactions"
)

type mip16SharedIndex struct {
	mu     sync.Mutex
	dir    string
	engine *mip16index.Engine
	stopCh chan struct{}
}

var (
	mip16SharedMu sync.Mutex
	mip16Shared   = map[string]*mip16SharedIndex{}
)

func openMip16SharedIndex(api *QueryAPIImpl, dir string) *mip16SharedIndex {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = dir
	}
	mip16SharedMu.Lock()
	defer mip16SharedMu.Unlock()
	if existing, ok := mip16Shared[abs]; ok {
		return existing
	}
	eng, recovered, err := mip16index.Open(abs, 1, mip16index.DefaultConfig())
	if err != nil {
		log.Warn("MIP-16 index open failed", "dir", abs, "err", err)
		return nil
	}
	if recovered {
		log.Info("MIP-16 index recovered from WAL", "dir", abs)
	}
	idx := &mip16SharedIndex{
		dir:    abs,
		engine: eng,
		stopCh: make(chan struct{}),
	}
	mip16Shared[abs] = idx
	if api.db != nil {
		go idx.syncLoop(api)
	}
	return idx
}

func (idx *mip16SharedIndex) syncLoop(api *QueryAPIImpl) {
	idx.syncOnce(api)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-idx.stopCh:
			return
		case <-ticker.C:
			idx.syncOnce(api)
		}
	}
}

func (idx *mip16SharedIndex) syncOnce(api *QueryAPIImpl) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	tx, err := api.db.BeginTemporalRo(ctx)
	if err != nil {
		return
	}
	defer tx.Rollback()
	// Committed view only: receipt reads during indexing must not mix with a newer reorg overlay.
	tx = rpchelper.PinToOverlay(tx, nil)

	headNum, err := rpchelper.GetLatestExecutedBlockNumber(tx)
	if err != nil {
		return
	}

	nextNum, err := idx.engine.Reconcile(headNum, func(n uint64) ([32]byte, bool) {
		h, herr := api.header(ctx, tx, n)
		if herr != nil || h == nil {
			return [32]byte{}, false
		}
		hh := h.Hash()
		return [32]byte(hh), hh != (common.Hash{})
	})
	if err != nil {
		log.Warn("MIP-16 reconcile failed", "err", err)
		return
	}
	if headNum == 0 || nextNum > headNum {
		return
	}

	cfg, err := api.chainConfig(ctx, tx)
	if err != nil {
		return
	}
	// An empty block or a cached first receipt says nothing about the retained prefix.
	if _, _, hasRange := idx.engine.IndexedRange(); !hasRange {
		floor, err := api.blocksAvailableFrom(ctx, tx, headNum)
		if err != nil {
			return
		}
		start := max(nextNum, floor)
		if start > headNum {
			return
		}
		if err := api.checkReceiptSourceAvailable(ctx, tx, start, 0); err != nil {
			if !errors.Is(err, state.ErrPruned) || api.checkReceiptSourceAvailable(ctx, tx, headNum, 0) != nil {
				return
			}
			start++
			hi := headNum
			for start < hi {
				mid := start + (hi-start)/2
				err := api.checkReceiptSourceAvailable(ctx, tx, mid, 0)
				if errors.Is(err, state.ErrPruned) {
					start = mid + 1
				} else if err != nil {
					return
				} else {
					hi = mid
				}
			}
		}
		if start != nextNum {
			idx.engine.SetStartBlockIfEmpty(start)
			nextNum = start
		}
	} else {
		// Detect confirmed pruning gap overtaking an existing index and reset to a new contiguous floor.
		floor, ferr := api.blocksAvailableFrom(ctx, tx, headNum)
		rcPruned := errors.Is(api.checkReceiptSourceAvailable(ctx, tx, nextNum, 0), state.ErrPruned)
		if (ferr == nil && floor > nextNum) || rcPruned {
			start := max(nextNum, floor)
			if start <= headNum {
				if err := api.checkReceiptSourceAvailable(ctx, tx, start, 0); errors.Is(err, state.ErrPruned) {
					if api.checkReceiptSourceAvailable(ctx, tx, headNum, 0) != nil {
						return
					}
					lo, hi := start+1, headNum
					for lo < hi {
						mid := lo + (hi-lo)/2
						merr := api.checkReceiptSourceAvailable(ctx, tx, mid, 0)
						if errors.Is(merr, state.ErrPruned) {
							lo = mid + 1
						} else if merr != nil {
							return
						} else {
							hi = mid
						}
					}
					start = lo
				} else if err != nil {
					return
				}
				log.Warn("MIP-16 index pruned gap detected; resetting index to new contiguous floor", "prevNext", nextNum, "newFloor", start)
				if err := idx.engine.ResetToFloor(start); err != nil {
					log.Warn("MIP-16 ResetToFloor failed", "err", err)
					return
				}
				nextNum = start
			}
		}
	}
	traceConfig := &config.TraceConfig{TracerConfig: new(json.RawMessage(`{"includePrecompiles":true}`))}
	for n := nextNum; n <= headNum; n++ {
		block, err := api.queryBlock(ctx, tx, n)
		if err != nil {
			return
		}
		ev, ok := buildErigonBlockEvent(ctx, tx, api, cfg, traceConfig, n, block)
		if !ok {
			return
		}
		if err := idx.engine.PushBlock(ev); err != nil {
			log.Warn("MIP-16 pushBlock failed", "block", n, "err", err)
			return
		}
	}
}

func buildErigonBlockEvent(
	ctx context.Context,
	tx kv.TemporalTx,
	api *QueryAPIImpl,
	cfg *chain.Config,
	traceConfig *config.TraceConfig,
	n uint64,
	block *types.Block,
) (mip16index.BlockEvent, bool) {
	first, err := api._txNumReader.Min(ctx, tx, n)
	if err != nil {
		return mip16index.BlockEvent{}, false
	}
	txns := block.Transactions()
	var posts []mip16index.Posting
	var allTraces []*TraceCallResult
	blockTraced := len(txns) == 0
	signer := types.MakeSigner(cfg, n, block.Time())
	if len(txns) > 0 && traceConfig != nil {
		header := block.HeaderNoCopy()
		engine := api.engine()
		blockCtx := transactions.NewEVMBlockContext(ctx, engine, header, tx, api.viewReader(), cfg)
		rules := blockCtx.Rules(cfg)
		allTraces = make([]*TraceCallResult, len(txns))
		blockTraced = true
		for i, txn := range txns {
			msg, merr := txn.AsMessage(*signer, &blockCtx.BaseFee, rules)
			if merr != nil {
				blockTraced = false
				break
			}
			tr, terr := api.traceTxAt(ctx, tx, engine, blockCtx, cfg, first+1+uint64(i), i, txn, msg)
			if terr != nil {
				blockTraced = false
				break
			}
			allTraces[i] = tr
		}
		if !blockTraced {
			allTraces = nil
		}
	}
	commitmentHistory, _ := api.commitmentHistoryEnabled(tx)
	var cacheable bool
	var postState *receipts.PostStateInfo
	if receipts.PostStateCalculated(cfg, n, commitmentHistory, api._blockReader) {
		postState = &receipts.PostStateInfo{Txns: txns, CommitmentHistory: commitmentHistory}
	} else {
		cacheable = api.receiptsGenerator.ReceiptCacheable(ctx, tx, block.HeaderNoCopy())
	}
	for i, txn := range txns {
		txNum := first + 1 + uint64(i)
		var from common.Address
		if sender, ok := txn.GetSender(); ok && !sender.IsZero() {
			from = sender.Value()
		} else {
			sender, serr := txn.Sender(*signer)
			if serr != nil {
				log.Warn("MIP-16 sender recovery failed, deferring block", "block", n, "tx", i, "err", serr)
				return mip16index.BlockEvent{}, false
			}
			from = sender.Value()
		}
		posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTxFrom, [20]byte(from)), TxIdx: uint32(i)})
		var toAddr *common.Address
		if to := txn.GetTo(); to != nil {
			toAddr = to
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTxTo, [20]byte(*to)), TxIdx: uint32(i)})
			if data := txn.GetData(); len(data) >= 4 {
				var sel [4]byte
				copy(sel[:], data[:4])
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddrSel(mip16index.TagTxToSel, [20]byte(*to), sel), TxIdx: uint32(i)})
			}
		} else {
			created := types.CreateAddress(from, txn.GetNonce())
			toAddr = &created
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTxTo, [20]byte(created)), TxIdx: uint32(i)})
		}
		rc, rcErr := api.queryTxReceipt(ctx, tx, cfg, block.HeaderNoCopy(), txn, i, txNum, cacheable, postState)
		if rcErr != nil || rc == nil {
			log.Warn("MIP-16 incomplete receipt, deferring block", "block", n, "tx", i, "err", rcErr)
			return mip16index.BlockEvent{}, false
		}
		okStatus := rc.Status == types.ReceiptStatusSuccessful
		if val := txn.GetValue(); val != nil && !val.IsZero() && okStatus {
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTxEthOut, [20]byte(from)), TxIdx: uint32(i)})
			if toAddr != nil {
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTxEthIn, [20]byte(*toAddr)), TxIdx: uint32(i)})
			}
		}
		for _, lg := range rc.Logs {
			la := [20]byte(lg.Address)
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagLogAddr, la), TxIdx: uint32(i)})
			for tp := 0; tp < len(lg.Topics) && tp < 4; tp++ {
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagTopic(tp, [32]byte(lg.Topics[tp])), TxIdx: uint32(i)})
			}
			if len(lg.Topics) >= 1 {
				t0 := [32]byte(lg.Topics[0])
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddrT0(la, t0), TxIdx: uint32(i)})
				if len(lg.Topics) >= 2 {
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagT0Ti(mip16index.TagLogT0T1, t0, [32]byte(lg.Topics[1])), TxIdx: uint32(i)})
				}
				if len(lg.Topics) >= 3 {
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagT0Ti(mip16index.TagLogT0T2, t0, [32]byte(lg.Topics[2])), TxIdx: uint32(i)})
				}
			}
		}
		if i < len(allTraces) && allTraces[i] != nil {
			posts = appendErigonTracePostings(posts, uint32(i), allTraces[i].Trace)
		}
	}
	return mip16index.BlockEvent{
		BlockNum:   n,
		BlockHash:  [32]byte(block.Hash()),
		ParentHash: [32]byte(block.ParentHash()),
		Miner:      [20]byte(block.Coinbase()),
		Timestamp:  block.Time(),
		Traced:     blockTraced,
		TxCount:    uint32(len(txns)),
		Postings:   posts,
	}, true
}

func appendErigonTracePostings(posts []mip16index.Posting, ti uint32, traces []*ParityTrace) []mip16index.Posting {
	for _, t := range traces {
		switch a := t.Action.(type) {
		case *CallTraceAction:
			ct := strings.ToUpper(a.CallType)
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceFrom, [20]byte(a.From)), TxIdx: ti})
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceTo, [20]byte(a.To)), TxIdx: ti})
			if len(a.Input) >= 4 {
				var sel [4]byte
				copy(sel[:], a.Input[:4])
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddrSel(mip16index.TagTraceToSel, [20]byte(a.To), sel), TxIdx: ti})
			}
			if a.Value.ToInt().Sign() > 0 && ct != "DELEGATECALL" && ct != "CALLCODE" {
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthOut, [20]byte(a.From)), TxIdx: ti})
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthIn, [20]byte(a.To)), TxIdx: ti})
				if len(t.TraceAddress) > 0 {
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthOut, [20]byte(a.From)), TxIdx: ti})
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthIn, [20]byte(a.To)), TxIdx: ti})
				}
			}
		case *CreateTraceAction:
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceFrom, [20]byte(a.From)), TxIdx: ti})
			var to *common.Address
			if cr, ok := t.Result.(*CreateTraceResult); ok && cr != nil && cr.Address != nil {
				to = cr.Address
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceTo, [20]byte(*to)), TxIdx: ti})
				if len(a.Init) >= 4 {
					var sel [4]byte
					copy(sel[:], a.Init[:4])
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddrSel(mip16index.TagTraceToSel, [20]byte(*to), sel), TxIdx: ti})
				}
			}
			if a.Value.ToInt().Sign() > 0 {
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthOut, [20]byte(a.From)), TxIdx: ti})
				if to != nil {
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthIn, [20]byte(*to)), TxIdx: ti})
				}
				if len(t.TraceAddress) > 0 {
					posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthOut, [20]byte(a.From)), TxIdx: ti})
					if to != nil {
						posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthIn, [20]byte(*to)), TxIdx: ti})
					}
				}
			}
		case *SuicideTraceAction:
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceFrom, [20]byte(a.Address)), TxIdx: ti})
			posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagTraceTo, [20]byte(a.RefundAddress)), TxIdx: ti})
			if a.Balance.ToInt().Sign() > 0 {
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthOut, [20]byte(a.Address)), TxIdx: ti})
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagEthIn, [20]byte(a.RefundAddress)), TxIdx: ti})
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthOut, [20]byte(a.Address)), TxIdx: ti})
				posts = append(posts, mip16index.Posting{H42: mip16index.HashTagAddr(mip16index.TagIntEthIn, [20]byte(a.RefundAddress)), TxIdx: ti})
			}
		}
	}
	return posts
}

const mip16CandidateBatchBlocks = 64

type mip16TxNumStream struct {
	ctx        context.Context
	tx         kv.TemporalTx
	api        *QueryAPIImpl
	plan       mip16index.ClausePlanFunc
	curLo      uint64
	curHi      uint64
	desc       bool
	needTraces bool
	getHash    func(uint64) ([32]byte, bool)

	buf         []mip16index.BlockTx
	pos         int
	hasMore     bool
	err         error
	cachedBn    uint64
	cachedFirst uint64
	hasCache    bool
	closed      bool
}

func (s *mip16TxNumStream) refill() error {
	if s.closed || !s.hasMore {
		return nil
	}
	cands, lastBlk, hasMore, ok := s.api.idx.engine.QueryCandidatesBatchPlanChecked(
		s.plan, s.curLo, s.curHi, s.desc, s.needTraces, mip16CandidateBatchBlocks, s.getHash,
	)
	if !ok {
		s.closed = true
		return &rpc.ResourceNotFoundError{Message: "query range changed during execution"}
	}
	s.buf = cands
	s.pos = 0
	s.hasMore = hasMore
	if hasMore {
		if s.desc {
			s.curHi = lastBlk - 1
		} else {
			s.curLo = lastBlk + 1
		}
	}
	return nil
}

func (s *mip16TxNumStream) HasNext() bool {
	if s.err != nil {
		return true
	}
	for s.pos >= len(s.buf) {
		if s.closed || !s.hasMore {
			return false
		}
		if err := s.refill(); err != nil {
			s.err = err
			return true
		}
	}
	return true
}

func (s *mip16TxNumStream) Next() (uint64, error) {
	if s.err != nil {
		err := s.err
		s.err = nil
		s.closed = true
		return 0, err
	}
	for s.pos >= len(s.buf) {
		if s.closed || !s.hasMore {
			return 0, nil
		}
		if err := s.refill(); err != nil {
			s.closed = true
			return 0, err
		}
	}
	bt := s.buf[s.pos]
	s.pos++
	if !s.hasCache || bt.BlockNum != s.cachedBn {
		first, err := s.api._txNumReader.Min(s.ctx, s.tx, bt.BlockNum)
		if err != nil {
			return 0, err
		}
		s.cachedBn = bt.BlockNum
		s.cachedFirst = first
		s.hasCache = true
	}
	return s.cachedFirst + 1 + uint64(bt.TxIndex), nil
}

func (s *mip16TxNumStream) Close() {
	s.closed = true
	s.buf = nil
	s.hasMore = false
}

func (api *QueryAPIImpl) mip16CandidateStream(
	ctx context.Context, tx kv.TemporalTx, plan mip16index.ClausePlanFunc, lo, hi uint64, desc, needTraces bool,
) (stream.U64, bool, error) {
	if plan == nil || api.idx == nil || api.idx.engine == nil {
		return nil, false, nil
	}
	getHash := func(n uint64) ([32]byte, bool) {
		h, herr := api.header(ctx, tx, n)
		if herr != nil || h == nil {
			return [32]byte{}, false
		}
		hh := h.Hash()
		return [32]byte(hh), hh != (common.Hash{})
	}
	cands, lastBlk, hasMore, ok := api.idx.engine.QueryCandidatesBatchPlanChecked(
		plan, lo, hi, desc, needTraces, mip16CandidateBatchBlocks, getHash,
	)
	if !ok {
		return nil, false, nil
	}
	curLo, curHi := lo, hi
	if hasMore {
		if desc {
			curHi = lastBlk - 1
		} else {
			curLo = lastBlk + 1
		}
	}
	return &mip16TxNumStream{
		ctx:        ctx,
		tx:         tx,
		api:        api,
		plan:       plan,
		curLo:      curLo,
		curHi:      curHi,
		desc:       desc,
		needTraces: needTraces,
		getHash:    getHash,
		buf:        cands,
		hasMore:    hasMore,
	}, true, nil
}

func erigonAddrsToRaw(addrs []common.Address) [][20]byte {
	out := make([][20]byte, len(addrs))
	for i, a := range addrs {
		out[i] = [20]byte(a)
	}
	return out
}

func erigonSelsToRaw(sels []hexutil.Bytes) [][4]byte {
	out := make([][4]byte, 0, len(sels))
	for _, s := range sels {
		if len(s) == 4 {
			var b [4]byte
			copy(b[:], s)
			out = append(out, b)
		}
	}
	return out
}

func mip16TxClauses(r *queryRequest) (mip16index.ClausePlanFunc, error) {
	var froms, tos []common.Address
	var sels []hexutil.Bytes
	if v, ok := r.filter["from"]; ok {
		var err error
		if froms, err = oneOrMany[common.Address](v); err != nil {
			return nil, err
		}
	}
	if v, ok := r.filter["to"]; ok {
		var err error
		if tos, err = oneOrMany[common.Address](v); err != nil {
			return nil, err
		}
	}
	if v, ok := r.filter["selector"]; ok {
		var err error
		if sels, err = oneOrMany[hexutil.Bytes](v); err != nil {
			return nil, err
		}
	}
	rf, rt, rs := erigonAddrsToRaw(froms), erigonAddrsToRaw(tos), erigonSelsToRaw(sels)
	return func(flags uint32, allTraced bool) ([][]uint64, bool) {
		return mip16index.BuildTxClauses(rf, rt, rs, flags, allTraced)
	}, nil
}

func mip16LogClauses(crit filters.FilterCriteria) mip16index.ClausePlanFunc {
	ra := erigonAddrsToRaw(crit.Addresses)
	rt := make([][][32]byte, len(crit.Topics))
	for i, alts := range crit.Topics {
		if len(alts) == 0 {
			continue
		}
		row := make([][32]byte, len(alts))
		for j, h := range alts {
			row[j] = [32]byte(h)
		}
		rt[i] = row
	}
	return func(flags uint32, _ bool) ([][]uint64, bool) {
		return mip16index.BuildLogClauses(ra, rt, flags)
	}
}

func mip16FrameClauses(r *queryRequest, primary string) (mip16index.ClausePlanFunc, error) {
	transfers := primary == "transfers"
	var froms, tos []common.Address
	var sels []hexutil.Bytes
	if v, ok := r.filter["from"]; ok {
		var err error
		if froms, err = oneOrMany[common.Address](v); err != nil {
			return nil, err
		}
	}
	if v, ok := r.filter["to"]; ok {
		var err error
		if tos, err = oneOrMany[common.Address](v); err != nil {
			return nil, err
		}
	}
	if !transfers {
		if v, ok := r.filter["selector"]; ok {
			var err error
			if sels, err = oneOrMany[hexutil.Bytes](v); err != nil {
				return nil, err
			}
		}
	}
	rf, rt, rs := erigonAddrsToRaw(froms), erigonAddrsToRaw(tos), erigonSelsToRaw(sels)
	return func(flags uint32, _ bool) ([][]uint64, bool) {
		return mip16index.BuildFrameClauses(rf, rt, rs, transfers, flags)
	}, nil
}

func envMip16Dir() string {
	return os.Getenv("ERIGON_MIP16_DIR")
}
