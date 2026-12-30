package executor

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// Sign makes the Epochly-Signature header. With the job's secret, a receiver can compute the same value
// and know that the call is from us and was not changed. timestamp is the Epochly-Timestamp header; receivers
// should refuse old ones, so a recorded call can't be sent again later.
func Sign(secret, runID, timestamp, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(runID + "." + timestamp + "." + body))
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}
