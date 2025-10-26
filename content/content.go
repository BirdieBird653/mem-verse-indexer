package content

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/xssnick/tonutils-go/tvm/cell"
)

var ErrInvalidMetadata = errors.New("invalid metadata")

type CoinMetadata struct {
	Name        string   `json:"name"`
	Symbol      string   `json:"symbol"`
	Decimals    int      `json:"decimals"`
	Image       string   `json:"image"`
	Description string   `json:"description"`
	Socials     string   `json:"socials"`
	SocialLinks []string `json:"socialLinks,omitempty"`
}

func dictKey(key string) *cell.Cell {
	h := sha256.New()
	h.Write([]byte(key))
	return cell.BeginCell().MustStoreSlice(h.Sum(nil), 256).EndCell()
}

func isValidString(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}

	if strings.Contains(string(b), "\u0000") {
		return false
	}

	return true
}

func parseContentData(s *cell.Slice) (string, error) {
	s, err := s.LoadRef()
	if err != nil {
		return "", err
	}

	prefix, err := s.LoadUInt(8)
	if err != nil {
		return "", err
	}

	if prefix == 0 {
		bs, err := s.LoadBinarySnake()
		if err != nil {
			return "", err
		}
		if !isValidString(bs) {
			return "", ErrInvalidMetadata
		}
		return string(bs), nil
	} else if prefix == 1 {
		dict, err := s.LoadDict(32)
		if err != nil {
			return "", err
		}

		kv, err := dict.LoadAll()
		if err != nil {
			return "", err
		}

		bs := make([]byte, 0)

		for _, v := range kv {
			b, err := v.Value.LoadBinarySnake()
			if err != nil {
				return "", err
			}

			bs = append(bs, b...)
		}

		if !isValidString(bs) {
			return "", ErrInvalidMetadata
		}
		return string(bs), nil
	}

	return "", ErrInvalidMetadata
}

func dictValue(dict *cell.Dictionary, key string) (string, error) {
	v, err := dict.LoadValue(dictKey(key))
	if err != nil {
		return "", err
	}

	return parseContentData(v)
}

func ParseCoinMetadata(c *cell.Cell) (*CoinMetadata, error) {
	cs := c.BeginParse()

	prefix, err := cs.LoadUInt(8)
	if err != nil {
		return nil, err
	}

	if prefix != 0 {
		return nil, ErrInvalidMetadata
	}

	dict, err := cs.LoadDict(256)
	if err != nil {
		return nil, err
	}

	name, err := dictValue(dict, "name")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	symbol, err := dictValue(dict, "symbol")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	decimals, err := dictValue(dict, "decimals")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	if decimals == "" {
		decimals = "9"
	}

	dec, err := strconv.ParseInt(decimals, 10, 64)
	if err != nil {
		return nil, err
	}

	if dec < 0 {
		return nil, ErrInvalidMetadata
	}

	image, err := dictValue(dict, "image")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	description, err := dictValue(dict, "description")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	socials, err := dictValue(dict, "socialsUrl")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	socialLinksStr, err := dictValue(dict, "social_links")
	if err != nil && !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		return nil, err
	}

	var socialLinks []string
	if !errors.Is(err, cell.ErrNoSuchKeyInDict) {
		if err := json.Unmarshal([]byte(socialLinksStr), &socialLinks); err != nil {
			return nil, err
		}
	}
	for _, l := range socialLinks {
		if !isValidString([]byte(l)) {
			return nil, ErrInvalidMetadata
		}
	}

	return &CoinMetadata{
		Name:        name,
		Symbol:      symbol,
		Decimals:    int(dec),
		Image:       image,
		Description: description,
		Socials:     socials,
		SocialLinks: socialLinks,
	}, nil
}
