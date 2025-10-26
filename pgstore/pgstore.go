package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"
	"github.com/ton-fun-tech/ton-fun-indexer/content"
	"github.com/ton-fun-tech/ton-fun-indexer/indexer"
	"github.com/ton-fun-tech/ton-fun-indexer/utils"
)

const (
	deploymentEventType = 1
	buyEventType        = 2
	sellEventType       = 3
	bondEventType       = 4
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) GetLastIndexedBlock(ctx context.Context) (int64, error) {
	row := s.pool.QueryRow(ctx, "SELECT value FROM globals WHERE key = 'last_indexed_block'")
	var value string
	err := row.Scan(&value)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	block, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, err
	}
	return block, nil
}

func (s *Store) SetLastIndexedBlock(ctx context.Context, block int64) error {
	_, err := s.pool.Exec(ctx, "INSERT INTO globals (key, value) VALUES ('last_indexed_block', $1) ON CONFLICT (key) DO UPDATE SET value = GREATEST(EXCLUDED.value::bigint, globals.value::bigint)::text", strconv.FormatInt(block, 10))
	return err
}

func (s *Store) IsTransactionIndexed(ctx context.Context, txHash string) (bool, error) {
	row := s.pool.QueryRow(ctx, "SELECT COUNT(*) FROM indexed_transactions WHERE tx_hash = $1", txHash)
	var count int64
	err := row.Scan(&count)
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (db *Store) FetchTxInfo(ctx context.Context, txs []*indexer.Transaction) (indexedTxsMap map[string]bool, coinsMap map[string]bool, mastersMap map[string]int, err error) {
	indexedTxsMap = make(map[string]bool, len(txs))
	coinsMap = make(map[string]bool, len(txs))
	mastersMap = make(map[string]int, len(txs))

	hashes := make([]string, 0, len(txs))
	addresses := make([]string, 0, len(txs))
	for _, tx := range txs {
		hashes = append(hashes, tx.Hash)
		addresses = append(addresses, tx.Account)
	}

	rows, err := db.pool.Query(ctx, `SELECT tx_hash FROM indexed_transactions WHERE tx_hash = ANY($1)`, hashes)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var hash string
		err := rows.Scan(&hash)
		if err != nil {
			return nil, nil, nil, err
		}
		indexedTxsMap[hash] = true
	}

	rows.Close()

	coinsRows, err := db.pool.Query(ctx, `SELECT address FROM coins WHERE address = ANY($1)`, addresses)
	if err != nil {
		return nil, nil, nil, err
	}
	defer coinsRows.Close()

	for coinsRows.Next() {
		var address string
		err := coinsRows.Scan(&address)
		if err != nil {
			return nil, nil, nil, err
		}
		coinsMap[address] = true
	}

	coinsRows.Close()

	mastersRows, err := db.pool.Query(ctx, `SELECT address, version FROM masters WHERE address = ANY($1) AND enabled`, addresses)
	if err != nil {
		return nil, nil, nil, err
	}
	defer mastersRows.Close()

	for mastersRows.Next() {
		var address string
		var version int
		err := mastersRows.Scan(&address, &version)
		if err != nil {
			return nil, nil, nil, err
		}
		mastersMap[address] = version
	}

	mastersRows.Close()

	return indexedTxsMap, coinsMap, mastersMap, nil
}

func (db *Store) HasCoin(ctx context.Context, address string) (bool, error) {
	var exists bool
	err := db.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coins WHERE address = $1)`, address).Scan(&exists)
	return exists, err
}

func (db *Store) HasMaster(ctx context.Context, address string) (bool, error) {
	var exists bool
	err := db.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM masters WHERE address = $1 AND enabled)`, address).Scan(&exists)
	return exists, err
}

type DeploymentEvent struct {
	AuthorAddress   string                `json:"authorAddress"`
	BclSupply       string                `json:"bclSupply"`
	CreatedAt       int64                 `json:"createdAt"`
	LastTradeDate   int64                 `json:"lastTradeDate"`
	LiqSupply       string                `json:"liqSupply"`
	Referral        string                `json:"referral"`
	RouterAddress   string                `json:"routerAddress"`
	TonLiqCollected string                `json:"tonLiqCollected"`
	TotalSupply     string                `json:"totalSupply"`
	TradingCloseFee string                `json:"tradingCloseFee"`
	TradingEnabled  bool                  `json:"tradingEnabled"`
	Metadata        *content.CoinMetadata `json:"metadata"`
	Type            string                `json:"type"`
}

func (s *Store) CoinCreated(ctx context.Context, event *indexer.CoinCreatedEvent) error {
	meta, err := content.ParseCoinMetadata(event.CoinData.Content)
	if err != nil {
		return indexer.ErrSkipped
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO indexed_transactions (tx_hash) VALUES ($1)", event.TxHash)
		if err != nil {
			return err
		}

		var masterID int64
		err = tx.QueryRow(ctx, "SELECT id FROM masters WHERE address = $1", utils.AddressToString(event.DeployedBy)).Scan(&masterID)
		if err != nil {
			log.Err(err).Str("coin", utils.AddressToString(event.Address)).Str("tx", event.TxHash).Str("master", utils.AddressToString(event.DeployedBy)).Msg("failed to get master id")
			return err
		}

		var id int64
		err = tx.QueryRow(ctx, "INSERT INTO coins (master_id, address, total_supply, admin, ttl, last_trade_date, ton_liq_collected, bcl_supply, liq_supply, author_address, fee_address, trading_fee_numerator, trading_fee_denominator, trading_enabled, referral, trading_close_fee, created_at, query_id, tx_hash, tx_utime, tx_lt, name, symbol, decimals, image, router_address, router_pton_wallet_address, social_links, lp_receiver, description, referral_partner) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31) ON CONFLICT DO NOTHING RETURNING id", masterID, utils.AddressToString(event.Address), event.CoinData.TotalSupply, utils.AddressToString(event.CoinData.Admin), event.CoinData.Ttl, event.CoinData.LastTradeDate, event.CoinData.TonLiqCollected, event.CoinData.BclSupply, event.CoinData.LiqSupply, utils.AddressToString(event.CoinData.AuthorAddress), utils.AddressToString(event.CoinData.FeeAddress), event.CoinData.TradingFeeNumerator, event.CoinData.TradingFeeDenominator, event.CoinData.TradingEnabled, utils.CellToBase64(event.CoinData.Referral), event.CoinData.TradingCloseFee, event.CreatedAt.Unix(), event.QueryId, event.TxHash, event.TxUtime, event.TxLt, meta.Name, meta.Symbol, meta.Decimals, meta.Image, utils.AddressToString(event.CoinData.RouterAddress), utils.AddressToString(event.CoinData.RouterPtonWalletAddress), meta.SocialLinks, utils.AddressToString(event.CoinData.LpReceiver), meta.Description, utils.ExtractPartnerFromReferral(event.CoinData.Referral)).Scan(&id)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			log.Err(err).Str("coin", utils.AddressToString(event.Address)).Str("tx", event.TxHash).Msg("failed to insert coin")
			return err
		}

		evt := &DeploymentEvent{
			AuthorAddress:   utils.AddressToString(event.CoinData.AuthorAddress),
			BclSupply:       event.CoinData.BclSupply.String(),
			CreatedAt:       event.CreatedAt.Unix(),
			LastTradeDate:   int64(event.CoinData.LastTradeDate),
			LiqSupply:       event.CoinData.LiqSupply.String(),
			Referral:        utils.CellToBase64(event.CoinData.Referral),
			RouterAddress:   utils.AddressToString(event.CoinData.RouterAddress),
			TonLiqCollected: event.CoinData.TonLiqCollected.String(),
			TotalSupply:     event.CoinData.TotalSupply.String(),
			TradingCloseFee: event.CoinData.TradingCloseFee.String(),
			TradingEnabled:  event.CoinData.TradingEnabled,
			Metadata:        meta,
			Type:            "deployment",
		}

		b, err := json.Marshal(evt)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, "INSERT INTO events (coin_id, coin_address, event_type, db_ref, event_data, tx_hash, tx_utime, tx_lt, query_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)", id, utils.AddressToString(event.Address), deploymentEventType, id, string(b), event.TxHash, event.TxUtime, event.TxLt, event.QueryId)
		if err != nil {
			return err
		}

		return nil
	})
}

type TradeEvent struct {
	NewSupply       string `json:"newSupply"`
	Referral        string `json:"referral"`
	SupplyDelta     string `json:"supplyDelta"`
	TonLiqCollected string `json:"tonLiqCollected"`
	TonValue        string `json:"tonValue"`
	Trader          string `json:"trader"`
	Type            string `json:"type"`
}

func (s *Store) CoinTrade(ctx context.Context, event *indexer.CoinTradeEvent) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO indexed_transactions (tx_hash) VALUES ($1)", event.TxHash)
		if err != nil {
			return err
		}

		var coinID int64
		err = tx.QueryRow(ctx, "UPDATE coins SET total_supply = $1, last_trade_date = $2, ton_liq_collected = $3 WHERE address = $4 RETURNING id", event.NewSupply, event.TxUtime, event.TonLiqCollected, utils.AddressToString(event.Address)).Scan(&coinID)
		if err != nil {
			log.Err(err).Str("coin", utils.AddressToString(event.Address)).Str("tx", event.TxHash).Msg("failed to update coin")
			return err
		}

		var id int64
		err = tx.QueryRow(ctx, "INSERT INTO trades (coin_id, is_buy, trader, ton_value, supply_delta, new_supply, ton_liq_collected, referral, created_at, query_id, tx_hash, tx_utime, tx_lt, referral_partner) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) RETURNING id", coinID, event.IsBuy, utils.AddressToString(event.Trader), event.TonValue, event.SupplyDelta, event.NewSupply, event.TonLiqCollected, utils.CellToBase64(event.Referral), event.CreatedAt.Unix(), event.QueryId, event.TxHash, event.TxUtime, event.TxLt, utils.ExtractPartnerFromReferral(event.Referral)).Scan(&id)
		if err != nil {
			return err
		}

		nType := sellEventType
		evtType := "sell"
		if event.IsBuy {
			nType = buyEventType
			evtType = "buy"
		}

		evt := &TradeEvent{
			NewSupply:       event.NewSupply.String(),
			Referral:        utils.CellToBase64(event.Referral),
			SupplyDelta:     event.SupplyDelta.String(),
			TonLiqCollected: event.TonLiqCollected.String(),
			TonValue:        event.TonValue.String(),
			Trader:          utils.AddressToString(event.Trader),
			Type:            evtType,
		}

		b, err := json.Marshal(evt)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, "INSERT INTO events (coin_id, coin_address, event_type, db_ref, event_data, tx_hash, tx_utime, tx_lt, query_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)", coinID, utils.AddressToString(event.Address), nType, id, string(b), event.TxHash, event.TxUtime, event.TxLt, event.QueryId)
		if err != nil {
			return err
		}

		return nil
	})
}

type BondEvent struct {
	JettonLiq string `json:"jettonLiq"`
	TonLiq    string `json:"tonLiq"`
	Type      string `json:"type"`
}

func (s *Store) CoinBonded(ctx context.Context, event *indexer.CoinBondedEvent) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var coinID int64
		err := tx.QueryRow(ctx, "UPDATE coins SET trading_enabled = false, total_supply = total_supply + $1, last_trade_date = $2 WHERE address = $3 RETURNING id", event.JettonLiq, event.TxUtime, utils.AddressToString(event.Address)).Scan(&coinID)
		if err != nil {
			log.Err(err).Str("coin", utils.AddressToString(event.Address)).Str("tx", event.TxHash).Msg("failed to update coin")
			return err
		}

		var id int64
		err = tx.QueryRow(ctx, "INSERT INTO bonded_coins (coin_id, ton_liq, jetton_liq, created_at, query_id, tx_hash, tx_utime, tx_lt) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id", coinID, event.TonLiq, event.JettonLiq, event.CreatedAt.Unix(), event.QueryId, event.TxHash, event.TxUtime, event.TxLt).Scan(&id)
		if err != nil {
			return err
		}

		evt := &BondEvent{
			JettonLiq: event.JettonLiq.String(),
			TonLiq:    event.TonLiq.String(),
			Type:      "sendLiq",
		}

		b, err := json.Marshal(evt)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, "INSERT INTO events (coin_id, coin_address, event_type, db_ref, event_data, tx_hash, tx_utime, tx_lt, query_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)", coinID, utils.AddressToString(event.Address), bondEventType, id, string(b), event.TxHash, event.TxUtime, event.TxLt, event.QueryId)
		if err != nil {
			return err
		}

		return nil
	})
}
