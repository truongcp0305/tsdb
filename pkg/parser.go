package pkg

import (
	"errors"

	"github.com/cespare/xxhash/v2"
)

func ParseFloatByte64(b []byte) (float64, error) {
	var intPart float64
	var fracPart float64
	div := 1.0

	dot := false

	for _, c := range b {
		if c == '.' {
			if dot {
				return 0, errors.New("multiple dots")
			}

			dot = true
			continue
		}

		if c < '0' || c > '9' {
			return 0, errors.New("invalid character")
		}

		d := float64(c - '0')

		if !dot {
			intPart = intPart*10 + d
		} else {
			div *= 10
			fracPart += d / div
		}
	}

	return intPart + fracPart, nil
}

func ParseByteInt64(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, errors.New("empty")
	}

	sign := int64(1)
	start := 0

	if b[0] == '-' {
		sign = -1
		start = 1

		if len(b) == 1 {
			return 0, errors.New("invalid number")
		}
	}

	var n int64

	for i := start; i < len(b); i++ {
		c := b[i]

		if c < '0' || c > '9' {
			return 0, errors.New("invalid character")
		}

		n = n*10 + int64(c-'0')
	}

	return n * sign, nil
}

func HashBytes(values []byte) uint64 {
	return xxhash.Sum64(values)
}
