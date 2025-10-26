package main

import (
	"context"
	"net/http"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ogen-go/ogen/middleware"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/ton-fun-tech/ton-fun-indexer/httphandler"
	"github.com/ton-fun-tech/ton-fun-indexer/indexer"
	"github.com/ton-fun-tech/ton-fun-indexer/internal/config"
	"github.com/ton-fun-tech/ton-fun-indexer/oas"
	"github.com/ton-fun-tech/ton-fun-indexer/pgread"
	"github.com/ton-fun-tech/ton-fun-indexer/pgstore"
)

func main() {
	zerolog.TimeFieldFormat = zerolog.TimeFormatUnix
	log.Logger = zerolog.New(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: "02/01 15:04:05"}).With().Timestamp().Logger()

	log.Info().Msg("starting...")

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, config.Config.DatabaseURL)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to connect to database")
	}

	log.Info().Msg("connected to database")

	store := pgstore.NewStore(pool)

	if config.Config.HostAPI {
		read := pgread.NewStore(pool)

		h := httphandler.NewHandler(read)

		o, err := oas.NewServer(h, oas.WithPathPrefix("/api/v1"), oas.WithMiddleware(func(req middleware.Request, next middleware.Next) (middleware.Response, error) {
			r, err := next(req)
			if err != nil {
				log.Error().Err(err).Msg("server error")
			}
			return r, err
		}))
		if err != nil {
			log.Fatal().Err(err).Msg("failed to create oas server")
		}

		go func() {
			http.Handle("/", o)
			log.Info().Msg("http server started")
			err := http.ListenAndServe(":8080", nil)
			if err != nil {
				log.Fatal().Err(err).Msg("http server error")
			}
		}()
	}

	idx := indexer.NewIndexer(store, store)

	if config.Config.UseBlockchainIndexer2 {
		bidx := indexer.NewBlockchainIndexer2(config.Config.ToncenterURL, config.Config.ToncenterAPIKey, idx, store, config.Config.ConcurrentBlocks)
		go bidx.LastBlockGetter(ctx)
		go bidx.Run(ctx)
		log.Info().Msg("blockchain indexer 2 started")
		err = bidx.Drive(ctx)
	} else {
		bidx := indexer.NewBlockchainIndexer(config.Config.ToncenterURL, config.Config.ToncenterAPIKey, idx, store, config.Config.ConcurrentBlocks)
		log.Info().Msg("blockchain indexer started")
		err = bidx.Run(ctx)
	}
	if err != nil {
		log.Fatal().Err(err).Msg("blockchain indexer error")
	}
}
