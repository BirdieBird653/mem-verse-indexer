package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/rs/zerolog/log"
)

const (
	initialErrorDelay = 100 * time.Millisecond
	maxRetries        = 12
	errorMulFactor    = 2
)

const blockTransactionsLimit = 512

var errNotOk = errors.New("response not ok")

type TransactionListener interface {
	OnBlock(ctx context.Context, txs []*Transaction) error
}

type BlockchainIndexerStore interface {
	GetLastIndexedBlock(ctx context.Context) (int64, error)
	SetLastIndexedBlock(ctx context.Context, block int64) error
	IsTransactionIndexed(ctx context.Context, txHash string) (bool, error)
}

type BlockchainIndexer struct {
	baseURL          string
	apiKey           string
	listener         TransactionListener
	store            BlockchainIndexerStore
	concurrentBlocks int
}

func NewBlockchainIndexer(baseURL string, apiKey string, listener TransactionListener, store BlockchainIndexerStore, concurrentBlocks int) *BlockchainIndexer {
	return &BlockchainIndexer{baseURL: baseURL, apiKey: apiKey, listener: listener, store: store, concurrentBlocks: concurrentBlocks}
}

func (b *BlockchainIndexer) get(ctx context.Context, path string, r any) error {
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

func (b *BlockchainIndexer) getRetry(ctx context.Context, path string, r any) error {
	delay := initialErrorDelay

	var err error
	for i := 0; i < maxRetries; i++ {
		err = b.get(ctx, path, r)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			time.Sleep(delay)
			delay *= errorMulFactor
		} else {
			return nil
		}
	}

	return err
}

type getLastMasterchainBlockResponse struct {
	Last struct {
		Seqno int64 `json:"seqno"`
	} `json:"last"`
}

func (b *BlockchainIndexer) getLastMasterchainBlock(ctx context.Context) (int64, error) {
	var r getLastMasterchainBlockResponse
	err := b.getRetry(ctx, "/masterchainInfo", &r)
	if err != nil {
		return 0, err
	}

	return r.Last.Seqno, nil
}

type getBlockTransactionsResponse struct {
	Transactions []*Transaction `json:"transactions"`
}

func (b *BlockchainIndexer) getBlockTransactions(ctx context.Context, block int64, offset int, limit int) ([]*Transaction, error) {
	var r getBlockTransactionsResponse
	err := b.getRetry(ctx, fmt.Sprintf("/transactionsByMasterchainBlock?seqno=%d&limit=%d&offset=%d&sort=asc", block, limit, offset), &r)
	if err != nil {
		return nil, err
	}

	return r.Transactions, nil
}

func (b *BlockchainIndexer) getAllBlockTransactions(ctx context.Context, block int64) ([]*Transaction, error) {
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

func (b *BlockchainIndexer) indexBlocks(ctx context.Context, fromBlock int64, toBlock int64) error {
	sz := toBlock - fromBlock + 1
	blockChans := make([]chan []*Transaction, sz)
	errChan := make(chan error, sz)

	for i, block := int64(0), fromBlock; block <= toBlock; i, block = i+1, block+1 {
		blockChans[i] = make(chan []*Transaction, 1)
		go func(ch chan<- []*Transaction, blk int64) {
			txs, err := b.getAllBlockTransactions(ctx, blk)
			if err != nil {
				errChan <- err
				close(ch)
				return
			}
			ch <- txs
			close(ch)
		}(blockChans[i], block)
	}

	for i, block := int64(0), fromBlock; block <= toBlock; i, block = i+1, block+1 {
		select {
		case err := <-errChan:
			return err
		case txs := <-blockChans[i]:
			err := b.indexBlockTxs(ctx, block, txs)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (b *BlockchainIndexer) indexBlockTxs(ctx context.Context, block int64, txs []*Transaction) error {
	err := b.listener.OnBlock(ctx, txs)
	if err != nil {
		log.Err(err).Int64("block", block).Msg("failed to index block")
		return err
	}

	err = b.store.SetLastIndexedBlock(ctx, block)
	if err != nil {
		return err
	}

	return nil
}

func (b *BlockchainIndexer) Run(ctx context.Context) error {
	for {
		lastBlock, err := b.getLastMasterchainBlock(ctx)
		if err != nil {
			return err
		}

		storedBlock, err := b.store.GetLastIndexedBlock(ctx)
		if err != nil {
			return err
		}

		if storedBlock >= lastBlock {
			time.Sleep(1 * time.Second)
			continue
		}

		fromBlock := storedBlock + 1
		toBlock := lastBlock
		if toBlock > storedBlock+int64(b.concurrentBlocks) {
			toBlock = storedBlock + int64(b.concurrentBlocks)
		}

		err = b.indexBlocks(ctx, fromBlock, toBlock)
		if err != nil {
			log.Err(err).Int64("from", fromBlock).Int64("to", toBlock).Msg("index blocks error, retrying")
			time.Sleep(5 * time.Second)
		}
	}
}
