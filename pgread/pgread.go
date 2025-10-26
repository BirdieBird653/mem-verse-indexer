package pgread

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ton-fun-tech/ton-fun-indexer/oas"
	"github.com/ton-fun-tech/ton-fun-indexer/utils"
	"github.com/xssnick/tonutils-go/address"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) GetEndCursor(ctx context.Context, coin string, reverse bool) (*int64, error) {
	args := make([]any, 0, 1)
	coinCond := ""
	if coin != "" {
		addr, err := address.ParseAddr(coin)
		if err != nil {
			return nil, err
		}
		coinCond = " WHERE coin_id = (SELECT id FROM coins WHERE address = $1)"
		args = append(args, utils.AddressToString(addr))
	}
	sortDir := "DESC"
	if reverse {
		sortDir = "ASC"
	}
	row := s.pool.QueryRow(ctx, fmt.Sprintf("SELECT id FROM events%s ORDER BY id %s LIMIT 1", coinCond, sortDir), args...)
	var id int64
	err := row.Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &id, nil
}

func (s *Store) GetEndCoinCursor(ctx context.Context, reverse bool) (*int64, error) {
	sortDir := "DESC"
	if reverse {
		sortDir = "ASC"
	}
	row := s.pool.QueryRow(ctx, fmt.Sprintf("SELECT id FROM coins ORDER BY id %s LIMIT 1", sortDir))
	var id int64
	err := row.Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &id, nil
}

func (s *Store) GetServerEvents(ctx context.Context, params oas.GetServerEventsParams) ([]oas.Event, error) {
	limit := int32(1000)
	if params.First.Set && params.First.Value < limit && params.First.Value > 0 {
		limit = params.First.Value
	}
	cond := ""
	args := make([]any, 0, 1)
	if params.After.Set {
		sgn := ">"
		if params.Reverse.Set && params.Reverse.Value {
			sgn = "<"
		}
		cond = fmt.Sprintf(" WHERE id %s $1", sgn)
		args = append(args, params.After.Value)
	}
	sortDir := "ASC"
	if params.Reverse.Set && params.Reverse.Value {
		sortDir = "DESC"
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf("SELECT id, coin_address, event_data, tx_hash, tx_utime, tx_lt, query_id FROM events%s ORDER BY id %s LIMIT %d", cond, sortDir, limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]oas.Event, 0)

	for rows.Next() {
		var id int64
		var coinAddress string
		var eventData []byte
		var txHash string
		var txUtime int64
		var txLt int64
		var queryId string

		err = rows.Scan(&id, &coinAddress, &eventData, &txHash, &txUtime, &txLt, &queryId)
		if err != nil {
			return nil, err
		}

		events = append(events, oas.Event{
			ID:          strconv.FormatInt(id, 10),
			CoinAddress: coinAddress,
			Event:       eventData,
			TxHash:      txHash,
			TxUtime:     txUtime,
			Lt:          strconv.FormatInt(txLt, 10),
			QueryId:     queryId,
		})
	}

	return events, nil
}

func (s *Store) GetCoinEvents(ctx context.Context, params oas.GetCoinEventsParams) ([]oas.Event, error) {
	addr, err := address.ParseAddr(params.Address)
	if err != nil {
		return nil, err
	}

	limit := int32(1000)
	if params.First.Set && params.First.Value < limit && params.First.Value > 0 {
		limit = params.First.Value
	}
	cond := " WHERE coin_id = (SELECT id FROM coins WHERE address = $1)"
	args := []any{utils.AddressToString(addr)}
	if params.After.Set {
		sgn := ">"
		if params.Reverse.Set && params.Reverse.Value {
			sgn = "<"
		}
		cond += fmt.Sprintf(" AND id %s $2", sgn)
		args = append(args, params.After.Value)
	}
	sortDir := "ASC"
	if params.Reverse.Set && params.Reverse.Value {
		sortDir = "DESC"
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf("SELECT id, coin_address, event_data, tx_hash, tx_utime, tx_lt, query_id FROM events%s ORDER BY id %s LIMIT %d", cond, sortDir, limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	events := make([]oas.Event, 0)

	for rows.Next() {
		var id int64
		var coinAddress string
		var eventData []byte
		var txHash string
		var txUtime int64
		var txLt int64
		var queryId string

		err = rows.Scan(&id, &coinAddress, &eventData, &txHash, &txUtime, &txLt, &queryId)
		if err != nil {
			return nil, err
		}

		events = append(events, oas.Event{
			ID:          strconv.FormatInt(id, 10),
			CoinAddress: coinAddress,
			Event:       eventData,
			TxHash:      txHash,
			TxUtime:     txUtime,
			Lt:          strconv.FormatInt(txLt, 10),
			QueryId:     queryId,
		})
	}

	return events, nil
}

func (s *Store) GetCoins(ctx context.Context, params oas.GetCoinsParams) ([]oas.Coin, error) {
	limit := int32(1000)
	if params.First.Set && params.First.Value < limit && params.First.Value > 0 {
		limit = params.First.Value
	}
	cond := ""
	args := make([]any, 0, 1)
	if params.After.Set {
		sgn := ">"
		if params.Reverse.Set && params.Reverse.Value {
			sgn = "<"
		}
		cond = fmt.Sprintf(" WHERE id %s $1", sgn)
		args = append(args, params.After.Value)
	}
	sortDir := "ASC"
	if params.Reverse.Set && params.Reverse.Value {
		sortDir = "DESC"
	}
	rows, err := s.pool.Query(ctx, fmt.Sprintf("SELECT id, address, total_supply, last_trade_date, ton_liq_collected, bcl_supply, liq_supply, author_address, trading_enabled, referral, trading_close_fee, created_at, name, symbol, decimals, image, router_address, description, social_links FROM coins%s ORDER BY id %s LIMIT %d", cond, sortDir, limit), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	coins := make([]oas.Coin, 0)

	for rows.Next() {
		var id int64
		var address string
		var totalSupply string
		var lastTradeDate int64
		var tonLiqCollected string
		var bclSupply string
		var liqSupply string
		var authorAddress string
		var tradingEnabled bool
		var referral string
		var tradingCloseFee string
		var createdAt int64
		var name string
		var symbol string
		var decimals int
		var image string
		var routerAddress string
		var description string
		var socialLinks []string

		err = rows.Scan(&id, &address, &totalSupply, &lastTradeDate, &tonLiqCollected, &bclSupply, &liqSupply, &authorAddress, &tradingEnabled, &referral, &tradingCloseFee, &createdAt, &name, &symbol, &decimals, &image, &routerAddress, &description, &socialLinks)
		if err != nil {
			return nil, err
		}

		coins = append(coins, oas.Coin{
			Address:       address,
			AuthorAddress: authorAddress,
			BclSupply:     bclSupply,
			CreatedAt:     createdAt,
			ID:            strconv.FormatInt(id, 10),
			LastTradeDate: lastTradeDate,
			LiqSupply:     liqSupply,
			Metadata: oas.CoinMetadata{
				Decimals:    decimals,
				Image:       image,
				Name:        name,
				Symbol:      symbol,
				Description: description,
				SocialLinks: socialLinks,
			},
			Referral:        referral,
			RouterAddress:   routerAddress,
			TonLiqCollected: tonLiqCollected,
			TotalSupply:     totalSupply,
			TradingCloseFee: tradingCloseFee,
			TradingEnabled:  tradingEnabled,
		})
	}

	return coins, nil
}

func (s *Store) GetCoin(ctx context.Context, params oas.GetCoinParams) (*oas.Coin, error) {
	addr, err := address.ParseAddr(params.Address)
	if err != nil {
		return nil, err
	}

	row := s.pool.QueryRow(ctx, "SELECT id, address, total_supply, last_trade_date, ton_liq_collected, bcl_supply, liq_supply, author_address, trading_enabled, referral, trading_close_fee, created_at, name, symbol, decimals, image, router_address FROM coins WHERE address = $1", utils.AddressToString(addr))
	var id int64
	var address string
	var totalSupply string
	var lastTradeDate int64
	var tonLiqCollected string
	var bclSupply string
	var liqSupply string
	var authorAddress string
	var tradingEnabled bool
	var referral string
	var tradingCloseFee string
	var createdAt int64
	var name string
	var symbol string
	var decimals int
	var image string
	var routerAddress string

	err = row.Scan(&id, &address, &totalSupply, &lastTradeDate, &tonLiqCollected, &bclSupply, &liqSupply, &authorAddress, &tradingEnabled, &referral, &tradingCloseFee, &createdAt, &name, &symbol, &decimals, &image, &routerAddress)
	if err != nil {
		return nil, err
	}

	return &oas.Coin{
		Address:       address,
		AuthorAddress: authorAddress,
		BclSupply:     bclSupply,
		CreatedAt:     createdAt,
		ID:            strconv.FormatInt(id, 10),
		LastTradeDate: lastTradeDate,
		LiqSupply:     liqSupply,
		Metadata: oas.CoinMetadata{
			Decimals: decimals,
			Image:    image,
			Name:     name,
			Symbol:   symbol,
		},
		Referral:        referral,
		RouterAddress:   routerAddress,
		TonLiqCollected: tonLiqCollected,
		TotalSupply:     totalSupply,
		TradingCloseFee: tradingCloseFee,
		TradingEnabled:  tradingEnabled,
	}, nil
}
