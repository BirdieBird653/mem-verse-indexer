package httphandler

import (
	"context"
	"net/http"
	"strconv"

	"github.com/ton-fun-tech/ton-fun-indexer/oas"
)

type DB interface {
	GetCoin(ctx context.Context, params oas.GetCoinParams) (*oas.Coin, error)
	GetCoinEvents(ctx context.Context, params oas.GetCoinEventsParams) ([]oas.Event, error)
	GetCoins(ctx context.Context, params oas.GetCoinsParams) ([]oas.Coin, error)
	GetServerEvents(ctx context.Context, params oas.GetServerEventsParams) ([]oas.Event, error)
	GetEndCursor(ctx context.Context, coin string, reverse bool) (*int64, error)
	GetEndCoinCursor(ctx context.Context, reverse bool) (*int64, error)
}

type Handler struct {
	db DB
}

func NewHandler(db DB) *Handler {
	return &Handler{db: db}
}

var _ oas.Handler = (*Handler)(nil)

func (h *Handler) NewError(ctx context.Context, err error) *oas.ErrorStatusCode {
	return &oas.ErrorStatusCode{
		StatusCode: http.StatusInternalServerError,
		Response: oas.Error{
			Message: "unknown error",
		},
	}
}

func (h *Handler) GetCoin(ctx context.Context, params oas.GetCoinParams) (*oas.Coin, error) {
	coin, err := h.db.GetCoin(ctx, params)
	if err != nil {
		return nil, err
	}

	return coin, nil
}

func (h *Handler) GetCoinEvents(ctx context.Context, params oas.GetCoinEventsParams) (*oas.GetCoinEventsOK, error) {
	evts, err := h.db.GetCoinEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	endCursor, err := h.db.GetEndCursor(ctx, params.Address, params.Reverse.Set && params.Reverse.Value)
	if err != nil {
		return nil, err
	}

	cursor := oas.NilString{}
	endCursorOut := oas.NilString{}
	if len(evts) > 0 {
		if endCursor != nil {
			endCursorOut.SetTo(strconv.FormatInt(*endCursor, 10))
		} else {
			endCursorOut.SetToNull()
		}
		lastId := evts[len(evts)-1].ID
		if lastId != endCursorOut.Value {
			cursor.SetTo(lastId)
		} else {
			cursor.SetToNull()
		}
	} else {
		cursor.SetToNull()
		endCursorOut.SetToNull()
	}

	return &oas.GetCoinEventsOK{
		Cursor:    cursor,
		EndCursor: endCursorOut,
		Items:     evts,
	}, nil
}

func (h *Handler) GetCoins(ctx context.Context, params oas.GetCoinsParams) (*oas.GetCoinsOK, error) {
	coins, err := h.db.GetCoins(ctx, params)
	if err != nil {
		return nil, err
	}

	endCursor, err := h.db.GetEndCoinCursor(ctx, params.Reverse.Set && params.Reverse.Value)
	if err != nil {
		return nil, err
	}

	cursor := oas.NilString{}
	endCursorOut := oas.NilString{}
	if len(coins) > 0 {
		if endCursor != nil {
			endCursorOut.SetTo(strconv.FormatInt(*endCursor, 10))
		} else {
			endCursorOut.SetToNull()
		}
		lastId := coins[len(coins)-1].ID
		if lastId != endCursorOut.Value {
			cursor.SetTo(lastId)
		} else {
			cursor.SetToNull()
		}
	} else {
		cursor.SetToNull()
		endCursorOut.SetToNull()
	}

	return &oas.GetCoinsOK{
		Cursor:    cursor,
		EndCursor: endCursorOut,
		Items:     coins,
	}, nil
}

func (h *Handler) GetServerEvents(ctx context.Context, params oas.GetServerEventsParams) (*oas.GetServerEventsOK, error) {
	evts, err := h.db.GetServerEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	endCursor, err := h.db.GetEndCursor(ctx, "", params.Reverse.Set && params.Reverse.Value)
	if err != nil {
		return nil, err
	}

	cursor := oas.NilString{}
	endCursorOut := oas.NilString{}
	if len(evts) > 0 {
		if endCursor != nil {
			endCursorOut.SetTo(strconv.FormatInt(*endCursor, 10))
		} else {
			endCursorOut.SetToNull()
		}
		lastId := evts[len(evts)-1].ID
		if lastId != endCursorOut.Value {
			cursor.SetTo(lastId)
		} else {
			cursor.SetToNull()
		}
	} else {
		cursor.SetToNull()
		endCursorOut.SetToNull()
	}

	return &oas.GetServerEventsOK{
		Cursor:    cursor,
		EndCursor: endCursorOut,
		Items:     evts,
	}, nil
}
