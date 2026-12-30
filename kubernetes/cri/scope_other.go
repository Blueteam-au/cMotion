//go:build !linux

package main

func localScope(request) (string, error) {
	return "", errScope
}
