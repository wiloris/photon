package ktstorage

import (
	"errors"
	"fmt"
)

// ErrRead distinguishes a local KT read failure from a network refresh failure.
var ErrRead = errors.New("e2ee: local KT storage read")

// ReadError marks a local failure while preserving its original cause.
func ReadError(err error) error {
	if err == nil || errors.Is(err, ErrRead) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrRead, err)
}
