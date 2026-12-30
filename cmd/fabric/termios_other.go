//go:build !windows && !linux && !darwin

package main

import (
	"errors"

	"golang.org/x/sys/unix"
)

func getTermios(int) (*unix.Termios, error) { return nil, errors.New("unsupported") }
func setTermios(int, *unix.Termios) error   { return errors.New("unsupported") }
