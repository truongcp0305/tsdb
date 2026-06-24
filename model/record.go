package model

type OpewationType byte

const (
	OpSet OpewationType = iota
	OpDel
)

type Record struct {
	CRC32 uint32
	Op    byte
	Key   []byte
	Value []byte
}
