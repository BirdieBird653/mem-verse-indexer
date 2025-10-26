package utils

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/tvm/cell"
)

func CellToBase64(c *cell.Cell) string {
	if c == nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(c.ToBOC())
}

func AddressToString(a *address.Address) string {
	if a == nil || a.IsAddrNone() {
		return ""
	}
	return fmt.Sprintf("%d:%s", a.Workchain(), strings.ToUpper(hex.EncodeToString(a.Data())))
}

func ExtractPartnerFromReferral(c *cell.Cell) string {
	if c == nil {
		return ""
	}

	cs := c.BeginParse()

	op, err := cs.LoadUInt(32)
	if err != nil {
		return ""
	}

	if op != 0xf7ecea4c {
		return ""
	}

	partner, err := cs.LoadAddr()
	if err != nil {
		return ""
	}

	return AddressToString(partner)
}
