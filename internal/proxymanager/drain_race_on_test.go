// SPDX-FileCopyrightText: 2026 Paulo Almeida
// SPDX-License-Identifier: MIT

//go:build race

package proxymanager

func init() {
	raceEnabled = true
}
