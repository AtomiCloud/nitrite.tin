package reserver

import (
	"github.com/AtomiCloud/nitrite.tin/lib/enricher"
)

type Count map[string]map[string]map[string]int

type LoginStore struct {
	UserData string
	Find     enricher.FindStore
}
