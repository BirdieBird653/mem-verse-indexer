package indexer

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/ton-fun-tech/ton-fun-indexer/internal/config"
	"github.com/ton-fun-tech/ton-fun-indexer/utils"
	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tlb"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

var ErrUnrelated = errors.New("unrelated transaction")
var ErrUnknownLog = errors.New("unknown log")
var ErrBadLog = errors.New("bad log")
var ErrSkipped = errors.New("skipped")

const opDeployCoin = 0xd7ab4f41
const opBuyLog = 0xcd78325d
const opSellLog = 0x5e97d116
const opSendLiqLog = 0xf6ab54f

type MessageContent struct {
	Body string `json:"body"`
}

type Message struct {
	Source         *string         `json:"source"`
	Destination    *string         `json:"destination"`
	InitState      *MessageContent `json:"init_state"`
	MessageContent MessageContent  `json:"message_content"`
}

type Transaction struct {
	Account string    `json:"account"`
	InMsg   *Message  `json:"in_msg"`
	OutMsgs []Message `json:"out_msgs"`
	Hash    string    `json:"hash"`
	Lt      string    `json:"lt"`
	Now     int64     `json:"now"`
}

type CoinData struct {
	TotalSupply             *big.Int
	Admin                   *address.Address
	Content                 *cell.Cell
	Ttl                     uint32
	LastTradeDate           uint32
	TonLiqCollected         *big.Int
	BclSupply               *big.Int
	LiqSupply               *big.Int
	AuthorAddress           *address.Address
	FeeAddress              *address.Address
	TradingFeeNumerator     uint16
	TradingFeeDenominator   uint16
	TradingEnabled          bool
	Referral                *cell.Cell
	TradingCloseFee         *big.Int
	RouterAddress           *address.Address
	RouterPtonWalletAddress *address.Address
	MaxTon                  *big.Int
	LpReceiver              *address.Address
}

type CoinCreatedEvent struct {
	DeployedBy *address.Address
	Address    *address.Address
	CoinData   *CoinData
	CreatedAt  time.Time
	QueryId    uint64
	TxUtime    int64
	TxLt       string
	TxHash     string
}

type CoinTradeEvent struct {
	Address         *address.Address
	IsBuy           bool
	Trader          *address.Address
	TonValue        *big.Int
	SupplyDelta     *big.Int
	NewSupply       *big.Int
	TonLiqCollected *big.Int
	Referral        *cell.Cell
	CreatedAt       time.Time
	QueryId         uint64
	TxUtime         int64
	TxLt            string
	TxHash          string
}

type CoinBondedEvent struct {
	Address   *address.Address
	TonLiq    *big.Int
	JettonLiq *big.Int
	CreatedAt time.Time
	QueryId   uint64
	TxUtime   int64
	TxLt      string
	TxHash    string
}

type EventReceiver interface {
	CoinCreated(ctx context.Context, event *CoinCreatedEvent) error
	CoinTrade(ctx context.Context, event *CoinTradeEvent) error
	CoinBonded(ctx context.Context, event *CoinBondedEvent) error
}

type CoinStore interface {
	HasCoin(ctx context.Context, address string) (bool, error)
	HasMaster(ctx context.Context, address string) (bool, error)

	FetchTxInfo(ctx context.Context, txs []*Transaction) (indexedTxsMap map[string]bool, coinsMap map[string]bool, mastersMap map[string]int, err error)
}

type indexerCounters struct {
	checked       int
	total         time.Duration
	masterTotal   time.Duration
	coinTotal     time.Duration
	coinBoc       time.Duration
	masterBoc     time.Duration
	coinReceive   time.Duration
	masterReceive time.Duration
	coinData      time.Duration
	fetchInfo     time.Duration
}

type Indexer struct {
	receiver EventReceiver
	store    CoinStore
	counters indexerCounters

	indexedTxsMap map[string]bool
	coinsMap      map[string]bool
	mastersMap    map[string]int
}

func NewIndexer(receiver EventReceiver, store CoinStore) *Indexer {
	return &Indexer{receiver: receiver, store: store}
}

func parseCoinData(data *cell.Cell, version int) (*CoinData, error) {
	cs := data.BeginParse()

	totalSupply, err := cs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	admin, err := cs.LoadAddr()
	if err != nil {
		return nil, err
	}

	content, err := cs.LoadRefCell()
	if err != nil {
		return nil, err
	}

	// wallet code
	_, err = cs.LoadRefCell()
	if err != nil {
		return nil, err
	}

	var ttl uint64
	if version == 1 {
		ttl, err = cs.LoadUInt(32)
		if err != nil {
			return nil, err
		}
	}

	lastTradeDate, err := cs.LoadUInt(32)
	if err != nil {
		return nil, err
	}

	tonLiqCollected, err := cs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	maxTon, err := cs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	var lpReceiver *address.Address
	if version >= 2 {
		lpReceiver, err = cs.LoadAddr()
		if err != nil {
			return nil, err
		}
	}

	innerCs, err := cs.LoadRef()
	if err != nil {
		return nil, err
	}

	bclSupply, err := innerCs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	liqSupply, err := innerCs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	authorAddress, err := innerCs.LoadAddr()
	if err != nil {
		return nil, err
	}

	feeAddress, err := innerCs.LoadAddr()
	if err != nil {
		return nil, err
	}

	tradingFeeNumerator, err := innerCs.LoadUInt(16)
	if err != nil {
		return nil, err
	}

	tradingFeeDenominator, err := innerCs.LoadUInt(16)
	if err != nil {
		return nil, err
	}

	tradingEnabled, err := innerCs.LoadBoolBit()
	if err != nil {
		return nil, err
	}

	referral, err := innerCs.LoadRefCell()
	if err != nil {
		return nil, err
	}

	// seed
	_, err = innerCs.LoadUInt(64)
	if err != nil {
		return nil, err
	}

	tradingCloseFee, err := innerCs.LoadBigCoins()
	if err != nil {
		return nil, err
	}

	dexCs, err := innerCs.LoadRef()
	if err != nil {
		return nil, err
	}

	routerAddress, err := dexCs.LoadAddr()
	if err != nil {
		return nil, err
	}

	routerPtonWalletAddress, err := dexCs.LoadAddr()
	if err != nil {
		return nil, err
	}

	return &CoinData{
		TotalSupply:             totalSupply,
		Admin:                   admin,
		Content:                 content,
		Ttl:                     uint32(ttl),
		LastTradeDate:           uint32(lastTradeDate),
		TonLiqCollected:         tonLiqCollected,
		BclSupply:               bclSupply,
		LiqSupply:               liqSupply,
		AuthorAddress:           authorAddress,
		FeeAddress:              feeAddress,
		TradingFeeNumerator:     uint16(tradingFeeNumerator),
		TradingFeeDenominator:   uint16(tradingFeeDenominator),
		TradingEnabled:          tradingEnabled,
		Referral:                referral,
		TradingCloseFee:         tradingCloseFee,
		RouterAddress:           routerAddress,
		RouterPtonWalletAddress: routerPtonWalletAddress,
		MaxTon:                  maxTon,
		LpReceiver:              lpReceiver,
	}, nil
}

func (idx *Indexer) handleMasterTransaction(ctx context.Context, tx *Transaction, masterVersion int) error {
	if tx.InMsg == nil {
		return ErrUnrelated
	}

	thisAddr, err := address.ParseRawAddr(tx.Account)
	if err != nil {
		return err
	}

	bodyBytes, err := base64.StdEncoding.DecodeString(tx.InMsg.MessageContent.Body)
	if err != nil {
		return err
	}

	bodyStart := time.Now()
	body, err := cell.FromBOC(bodyBytes)
	idx.counters.masterBoc += time.Since(bodyStart)
	if err != nil {
		return err
	}

	cs := body.BeginParse()

	opcode, err := cs.LoadUInt(32)
	if err != nil {
		return ErrUnrelated
	}

	if opcode != opDeployCoin {
		return ErrUnrelated
	}

	queryId, err := cs.LoadUInt(64)
	if err != nil {
		return ErrUnrelated
	}

	if len(tx.OutMsgs) == 0 {
		return ErrUnrelated
	}

	outMsg := tx.OutMsgs[0]

	if outMsg.InitState == nil {
		return ErrUnrelated
	}

	initStateBytes, err := base64.StdEncoding.DecodeString(outMsg.InitState.Body)
	if err != nil {
		return err
	}

	initStateStart := time.Now()
	initState, err := cell.FromBOC(initStateBytes)
	idx.counters.masterBoc += time.Since(initStateStart)
	if err != nil {
		return err
	}

	var stateInit tlb.StateInit
	err = tlb.LoadFromCell(&stateInit, initState.BeginParse())
	if err != nil {
		return err
	}

	coinAddress := stateInit.CalcAddress(0)

	coinDataStart := time.Now()
	coinData, err := parseCoinData(stateInit.Data, masterVersion)
	idx.counters.coinData += time.Since(coinDataStart)
	if err != nil {
		return err
	}

	coinCreatedStart := time.Now()
	err = idx.receiver.CoinCreated(ctx, &CoinCreatedEvent{
		DeployedBy: thisAddr,
		Address:    coinAddress,
		CoinData:   coinData,
		CreatedAt:  time.Now(),
		QueryId:    queryId,
		TxUtime:    tx.Now,
		TxLt:       tx.Lt,
		TxHash:     tx.Hash,
	})
	if err == nil {
		idx.coinsMap[utils.AddressToString(coinAddress)] = true
	} else if errors.Is(err, ErrSkipped) {
		err = nil
	}
	idx.counters.masterReceive += time.Since(coinCreatedStart)
	return err
}

func (idx *Indexer) handleCoinLog(ctx context.Context, tx *Transaction, coinAddress *address.Address, queryId uint64, log Message) error {
	bodyBytes, err := base64.StdEncoding.DecodeString(log.MessageContent.Body)
	if err != nil {
		return err
	}

	bodyStart := time.Now()
	body, err := cell.FromBOC(bodyBytes)
	idx.counters.coinBoc += time.Since(bodyStart)
	if err != nil {
		return err
	}

	cs := body.BeginParse()

	opcode, err := cs.LoadUInt(32)
	if err != nil {
		return ErrUnrelated
	}

	if opcode == opBuyLog || opcode == opSellLog {
		isBuy := opcode == opBuyLog

		trader, err := cs.LoadAddr()
		if err != nil {
			return ErrBadLog
		}

		tonValue, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		supplyDelta, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		newSupply, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		tonLiqCollected, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		referralS, err := cs.LoadMaybeRef()
		if err != nil {
			return ErrBadLog
		}

		var referral *cell.Cell
		if referralS != nil {
			referral, err = referralS.ToCell()
			if err != nil {
				return err
			}
		}

		coinTradeStart := time.Now()
		err = idx.receiver.CoinTrade(ctx, &CoinTradeEvent{
			Address:         coinAddress,
			IsBuy:           isBuy,
			Trader:          trader,
			TonValue:        tonValue,
			SupplyDelta:     supplyDelta,
			NewSupply:       newSupply,
			TonLiqCollected: tonLiqCollected,
			Referral:        referral,
			CreatedAt:       time.Now(),
			QueryId:         queryId,
			TxUtime:         tx.Now,
			TxLt:            tx.Lt,
			TxHash:          tx.Hash,
		})
		idx.counters.coinReceive += time.Since(coinTradeStart)
		return err
	} else if opcode == opSendLiqLog {
		tonLiq, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		jettonLiq, err := cs.LoadBigCoins()
		if err != nil {
			return ErrBadLog
		}

		coinBondedStart := time.Now()
		err = idx.receiver.CoinBonded(ctx, &CoinBondedEvent{
			Address:   coinAddress,
			TonLiq:    tonLiq,
			JettonLiq: jettonLiq,
			CreatedAt: time.Now(),
			QueryId:   queryId,
			TxUtime:   tx.Now,
			TxLt:      tx.Lt,
			TxHash:    tx.Hash,
		})
		idx.counters.coinReceive += time.Since(coinBondedStart)
		return err
	}

	return ErrUnknownLog
}

func (idx *Indexer) handleCoinTransaction(ctx context.Context, tx *Transaction) error {
	if tx.InMsg == nil {
		return ErrUnrelated
	}

	logs := make([]Message, 0)
	for _, msg := range tx.OutMsgs {
		if msg.Destination != nil {
			continue
		}

		logs = append(logs, msg)
	}

	if len(logs) == 0 {
		return ErrUnrelated
	}

	bodyBytes, err := base64.StdEncoding.DecodeString(tx.InMsg.MessageContent.Body)
	if err != nil {
		return err
	}

	bodyStart := time.Now()
	body, err := cell.FromBOC(bodyBytes)
	idx.counters.coinBoc += time.Since(bodyStart)
	if err != nil {
		return err
	}

	cs := body.BeginParse()

	_, err = cs.LoadUInt(32)
	if err != nil {
		return ErrUnrelated
	}

	queryId, err := cs.LoadUInt(64)
	if err != nil {
		return ErrUnrelated
	}

	coinAddress, err := address.ParseRawAddr(tx.Account)
	if err != nil {
		return err
	}

	for _, log := range logs {
		err = idx.handleCoinLog(ctx, tx, coinAddress, queryId, log)
		if err != nil {
			return err
		}
	}

	return nil
}

func (idx *Indexer) OnBlock(ctx context.Context, txs []*Transaction) error {
	var err error
	fetchInfoStart := time.Now()
	idx.indexedTxsMap, idx.coinsMap, idx.mastersMap, err = idx.store.FetchTxInfo(ctx, txs)
	idx.counters.fetchInfo += time.Since(fetchInfoStart)
	if err != nil {
		return err
	}

	for _, tx := range txs {
		if idx.indexedTxsMap[tx.Hash] {
			continue
		}

		err := idx.OnTransaction(ctx, tx)
		if err != nil && !errors.Is(err, ErrUnrelated) {
			return err
		}
	}

	return nil
}

func (idx *Indexer) OnTransaction(ctx context.Context, tx *Transaction) error {
	if idx.counters.checked%15000 == 0 {
		if config.Config.PrintIndexerPerf {
			log.Info().Int("checked", idx.counters.checked).Str("perf", fmt.Sprintf("%+v", idx.counters)).Msg("checked")
		}
		idx.counters = indexerCounters{}
	}

	idx.counters.checked++
	totalStart := time.Now()

	v, ok := idx.mastersMap[tx.Account]
	if ok {
		masterStart := time.Now()
		err := idx.handleMasterTransaction(ctx, tx, v)
		idx.counters.masterTotal += time.Since(masterStart)
		idx.counters.total += time.Since(totalStart)
		return err
	}

	if idx.coinsMap[tx.Account] {
		coinStart := time.Now()
		err := idx.handleCoinTransaction(ctx, tx)
		idx.counters.coinTotal += time.Since(coinStart)
		idx.counters.total += time.Since(totalStart)
		return err
	}

	idx.counters.total += time.Since(totalStart)

	return ErrUnrelated
}
