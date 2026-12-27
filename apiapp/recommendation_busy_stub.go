//go:build !cgo

package server

func isRecommendationBusy(error) bool { return false }
