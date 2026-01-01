package model

// ScripMasterRecord represents a single row in the Dhan master scrip CSV
type ScripMasterRecord struct {
	SecurityID      string
	RefID           string
	Symbol          string // e.g., NIFTY
	Description     string // e.g., NIFTY 25 JAN 22000 CE (This is a guess, need to verify format)
	ExchangeSegment string // NSE_FNO
	InstrumentType  string // OPTIDX (Option Index)
	Expiry          string // Format TBD, likely YYYY-MM-DD
	StrikePrice     float64
	OptionType      string // CE/PE
}
