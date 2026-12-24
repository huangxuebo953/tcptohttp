package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"HttpToTcp/proto"
)

type Signer struct {
	secret  []byte
	maxSkew int64
	enabled bool
}

func NewSigner(secret string, maxSkew time.Duration, enabled bool) *Signer {
	sec := int64(maxSkew.Seconds())
	if sec <= 0 {
		sec = 60
	}
	return &Signer{
		secret:  []byte(secret),
		maxSkew: sec,
		enabled: enabled,
	}
}

func calcSign(m proto.BasisMessage, secret []byte) string {
	raw := fmt.Sprintf("%s\n%d\n%t\n%s\n%s\n%d", m.ReqID, m.Type, m.Success, m.Describe, m.Content, m.Timestamp)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(raw))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Signer) Sign(m *proto.BasisMessage) error {
	if s == nil || m == nil || !s.enabled || len(s.secret) == 0 {
		return nil
	}
	if m.Timestamp == 0 {
		m.Timestamp = time.Now().Unix()
	}
	m.Sign = calcSign(*m, s.secret)
	return nil
}

func (s *Signer) Verify(m proto.BasisMessage) error {
	if s == nil || !s.enabled {
		return nil
	}
	if len(s.secret) == 0 {
		return errors.New("empty secret")
	}
	if m.Timestamp == 0 || m.Sign == "" {
		return errors.New("missing timestamp or sign")
	}

	diff := time.Now().Unix() - m.Timestamp
	if diff < 0 {
		diff = -diff
	}
	if diff > s.maxSkew {
		return errors.New("timestamp expired")
	}

	exp, err := hex.DecodeString(calcSign(m, s.secret))
	act, err2 := hex.DecodeString(m.Sign)
	if err != nil || err2 != nil || !hmac.Equal(exp, act) {
		return errors.New("invalid sign")
	}
	return nil
}
