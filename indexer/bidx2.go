package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/ton-fun-tech/ton-fun-indexer/internal/config"
)

type requestType int

const (
	requestTypeSendBlock requestType = iota
	requestTypeAckBlock
	requestTypeRegetBlock
)

type block struct {
	seqno int64
	txs   []*Transaction
}

type performanceCounters struct {
	total        time.Duration
	getWait      time.Duration
	listenerWait time.Duration
	regetWait    time.Duration
	regets       int
	ackWait      time.Duration
}

type otherCounters struct {
	retries atomic.Uint64
}

type BlockchainIndexer2 struct {
	baseURL  string
	apiKey   string
	listener TransactionListener
	store    BlockchainIndexerStore

	requests  chan requestType
	blockChan chan block

	mu             sync.Mutex
	blocks         []block
	nextBlock      int64
	currentIdx     int
	updateNotifier chan struct{}
	regetNotifier  chan struct{}

	lastBlock   int64
	lastBlockMu sync.RWMutex

	performanceCounters performanceCounters

	otherCounters otherCounters
}

func NewBlockchainIndexer2(baseURL string, apiKey string, listener TransactionListener, store BlockchainIndexerStore, concurrentBlocks int) *BlockchainIndexer2 {
	return &BlockchainIndexer2{
		baseURL: baseURL, apiKey: apiKey, listener: listener, store: store,
		requests:  make(chan requestType, 1),
		blockChan: make(chan block, 1),

		mu:             sync.Mutex{},
		blocks:         make([]block, concurrentBlocks),
		nextBlock:      0,
		currentIdx:     0,
		updateNotifier: make(chan struct{}, concurrentBlocks),
		regetNotifier:  make(chan struct{}, 1),

		lastBlock:   0,
		lastBlockMu: sync.RWMutex{},
	}
}

func (b *BlockchainIndexer2) get(ctx context.Context, path string, r any) error {
	request, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("%s%s", b.baseURL, path), nil)
	if err != nil {
		return err
	}

	request.Header.Add("X-Api-Key", b.apiKey)

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return errNotOk
	}

	bs, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}

	err = json.NewDecoder(bytes.NewReader(bs)).Decode(r)
	if err != nil {
		return err
	}

	return nil
}

func (b *BlockchainIndexer2) getRetry(ctx context.Context, path string, r any) error {
	delay := initialErrorDelay

	var err error
	for i := 0; i < maxRetries; i++ {
		err = b.get(ctx, path, r)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			b.otherCounters.retries.Add(1)
			time.Sleep(delay)
			delay *= errorMulFactor
		} else {
			return nil
		}
	}

	return err
}

func (b *BlockchainIndexer2) getLastMasterchainBlock(ctx context.Context) (int64, error) {
	var r getLastMasterchainBlockResponse
	err := b.getRetry(ctx, "/masterchainInfo", &r)
	if err != nil {
		return 0, err
	}

	return r.Last.Seqno, nil
}

func (b *BlockchainIndexer2) getBlockTransactions(ctx context.Context, block int64, offset int, limit int) ([]*Transaction, error) {
	var r getBlockTransactionsResponse
	err := b.getRetry(ctx, fmt.Sprintf("/transactionsByMasterchainBlock?seqno=%d&limit=%d&offset=%d&sort=asc", block, limit, offset), &r)
	if err != nil {
		return nil, err
	}

	return r.Transactions, nil
}

func (b *BlockchainIndexer2) getAllBlockTransactions(ctx context.Context, block int64) ([]*Transaction, error) {
	offset := 0
	txs := make([]*Transaction, 0)

	for {
		chunkTxs, err := b.getBlockTransactions(ctx, block, offset, blockTransactionsLimit)
		if err != nil {
			return nil, err
		}

		txs = append(txs, chunkTxs...)

		if len(chunkTxs) < blockTransactionsLimit {
			break
		}

		offset += blockTransactionsLimit
	}

	return txs, nil
}

func (b *BlockchainIndexer2) requestBlock(ctx context.Context, seqno int64, idx int, re bool) {
	go func() {
		for {
			b.lastBlockMu.RLock()
			lb := b.lastBlock
			b.lastBlockMu.RUnlock()

			if seqno <= lb {
				break
			}

			time.Sleep(1 * time.Second)
		}

		var txs []*Transaction
		var err error
		for {
			txs, err = b.getAllBlockTransactions(ctx, seqno)
			if err != nil {
				log.Err(err).Int64("seqno", seqno).Msg("failed to get block transactions, retrying")
				time.Sleep(1 * time.Second)
				continue
			}
			break
		}

		b.mu.Lock()
		b.blocks[idx] = block{seqno: seqno, txs: txs}
		b.mu.Unlock()
		if re {
			b.regetNotifier <- struct{}{}
		} else {
			b.updateNotifier <- struct{}{}
		}
	}()
}

func (b *BlockchainIndexer2) LastBlockGetter(ctx context.Context) error {
	for {
		lastBlock, err := b.getLastMasterchainBlock(ctx)
		if err != nil {
			log.Err(err).Msg("failed to get last masterchain block, retrying")
			time.Sleep(3 * time.Second)
			continue
		}

		b.lastBlockMu.Lock()
		b.lastBlock = lastBlock
		b.lastBlockMu.Unlock()

		time.Sleep(1 * time.Second)
	}
}

func (b *BlockchainIndexer2) Run(ctx context.Context) error {
	nb, err := b.store.GetLastIndexedBlock(ctx)
	if err != nil {
		return err
	}

	b.nextBlock = nb + 1
	for i := 0; i < len(b.blocks); i++ {
		b.requestBlock(ctx, b.nextBlock+int64(i), i, false)
		time.Sleep(500 * time.Millisecond)
	}

	for {
		request := <-b.requests
		switch request {
		case requestTypeSendBlock:
			b.mu.Lock()
			if b.blocks[b.currentIdx].seqno == b.nextBlock {
				b.blockChan <- b.blocks[b.currentIdx]
				b.mu.Unlock()
			} else {
				b.mu.Unlock()
				for {
					<-b.updateNotifier
					b.mu.Lock()
					if b.blocks[b.currentIdx].seqno == b.nextBlock {
						b.blockChan <- b.blocks[b.currentIdx]
						b.mu.Unlock()
						break
					}
					b.mu.Unlock()
				}
			}
		case requestTypeAckBlock:
			err := b.store.SetLastIndexedBlock(ctx, b.nextBlock)
			if err != nil {
				return err
			}

			b.requestBlock(ctx, b.nextBlock+int64(len(b.blocks)), b.currentIdx, false)

			b.currentIdx = (b.currentIdx + 1) % len(b.blocks)
			b.nextBlock++
		case requestTypeRegetBlock:
			b.requestBlock(ctx, b.nextBlock, b.currentIdx, true)
			<-b.regetNotifier
		}
	}
}

func (b *BlockchainIndexer2) Get() []*Transaction {
	b.requests <- requestTypeSendBlock
	return (<-b.blockChan).txs
}

func (b *BlockchainIndexer2) Ack() {
	b.requests <- requestTypeAckBlock
}

func (b *BlockchainIndexer2) Reget() {
	b.requests <- requestTypeRegetBlock
}

func (b *BlockchainIndexer2) Drive(ctx context.Context) error {
	start := time.Now()
	blocks := 0

mainloop:
	for {
		cycleStart := time.Now()

		localStart := time.Now()
		log.Info().Msg("getting block")
		txs := b.Get()
		log.Info().Msg("got block")
		b.performanceCounters.getWait += time.Since(localStart)

		localStart = time.Now()
		log.Info().Msg("processing block")
		err := b.listener.OnBlock(ctx, txs)
		log.Info().Msg("processed block")
		b.performanceCounters.listenerWait += time.Since(localStart)
		if err != nil {
			log.Err(err).Msg("bad block, regetting")
			localStart = time.Now()
			b.Reget()
			b.performanceCounters.regetWait += time.Since(localStart)
			b.performanceCounters.regets++
			continue mainloop
		}

		localStart = time.Now()
		log.Info().Msg("acking block")
		b.Ack()
		log.Info().Msg("acked block")
		b.performanceCounters.ackWait += time.Since(localStart)

		b.performanceCounters.total += time.Since(cycleStart)

		blocks++
		if blocks%100 == 0 {
			if config.Config.PrintBps {
				log.Info().Int("blocks", blocks).Dur("duration", time.Since(start)).Float64("blocks/s", float64(blocks)/time.Since(start).Seconds()).Msg("indexed blocks")
			}

			if config.Config.PrintPerf {
				log.Info().Str("perf", fmt.Sprintf("%+v", b.performanceCounters)).Uint64("retries", b.otherCounters.retries.Load()).Msg("stats")
			}

			b.performanceCounters = performanceCounters{}
		}
	}
}
