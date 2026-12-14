package auth

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// JSON Web Tokens and keys (RFC 7515, 7517, 7519), as far as RabbitMQ's
// OAuth 2 backend uses them: compact JWS tokens signed with RSA, RSA-PSS,
// ECDSA, EdDSA or HMAC keys given as PEM files or JWKs.

// errInvalidToken is a token that cannot be decoded.
var errInvalidToken = errors.New("provided token is invalid")

type jwtParts struct {
	header    map[string]any
	claims    map[string]any
	signed    string // header.payload
	signature []byte
}

func b64(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

func decodeJSON(b []byte) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var m map[string]any
	if err := d.Decode(&m); err != nil || m == nil {
		return nil, errInvalidToken
	}
	return m, nil
}

// parseJWT decodes a compact token without checking its signature.
func parseJWT(token string) (*jwtParts, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, errInvalidToken
	}
	hb, err := b64(parts[0])
	if err != nil {
		return nil, errInvalidToken
	}
	pb, err := b64(parts[1])
	if err != nil {
		return nil, errInvalidToken
	}
	sig, err := b64(parts[2])
	if err != nil {
		return nil, errInvalidToken
	}
	h, err := decodeJSON(hb)
	if err != nil {
		return nil, err
	}
	c, err := decodeJSON(pb)
	if err != nil {
		return nil, err
	}
	return &jwtParts{header: h, claims: c, signed: parts[0] + "." + parts[1], signature: sig}, nil
}

// verify checks the signature with key; algs, when not empty, restricts the
// algorithms accepted.
func (t *jwtParts) verify(key any, algs []string) bool {
	alg, _ := t.header["alg"].(string)
	if len(algs) > 0 && !contains(algs, alg) {
		return false
	}
	var h crypto.Hash
	switch alg {
	case "RS256", "PS256", "ES256", "HS256":
		h = crypto.SHA256
	case "RS384", "PS384", "ES384", "HS384":
		h = crypto.SHA384
	case "RS512", "PS512", "ES512", "HS512":
		h = crypto.SHA512
	case "EdDSA", "Ed25519":
		k, ok := key.(ed25519.PublicKey)
		return ok && ed25519.Verify(k, []byte(t.signed), t.signature)
	default:
		return false
	}
	digest := func() []byte {
		var w interface {
			Write([]byte) (int, error)
			Sum([]byte) []byte
		}
		switch h {
		case crypto.SHA256:
			w = sha256.New()
		case crypto.SHA384:
			w = sha512.New384()
		default:
			w = sha512.New()
		}
		w.Write([]byte(t.signed))
		return w.Sum(nil)
	}
	switch alg[:2] {
	case "RS":
		k, ok := key.(*rsa.PublicKey)
		return ok && rsa.VerifyPKCS1v15(k, h, digest(), t.signature) == nil
	case "PS":
		k, ok := key.(*rsa.PublicKey)
		return ok && rsa.VerifyPSS(k, h, digest(), t.signature, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}) == nil
	case "ES":
		k, ok := key.(*ecdsa.PublicKey)
		if !ok {
			return false
		}
		size := (k.Curve.Params().BitSize + 7) / 8
		if len(t.signature) != 2*size {
			return false
		}
		r := new(big.Int).SetBytes(t.signature[:size])
		s := new(big.Int).SetBytes(t.signature[size:])
		return ecdsa.Verify(k, digest(), r, s)
	case "HS":
		k, ok := key.([]byte)
		if !ok {
			return false
		}
		var m interface {
			Write([]byte) (int, error)
			Sum([]byte) []byte
		}
		switch h {
		case crypto.SHA256:
			m = hmac.New(sha256.New, k)
		case crypto.SHA384:
			m = hmac.New(sha512.New384, k)
		default:
			m = hmac.New(sha512.New, k)
		}
		m.Write([]byte(t.signed))
		return hmac.Equal(m.Sum(nil), t.signature)
	}
	return false
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// ParsePEMKey reads a public key from PEM: a public key (PKIX or PKCS #1)
// or an X.509 certificate.
func ParsePEMKey(data []byte) (any, error) {
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			return nil, errors.New("invalid_pem_string")
		}
		switch block.Type {
		case "PUBLIC KEY":
			return x509.ParsePKIXPublicKey(block.Bytes)
		case "RSA PUBLIC KEY":
			return x509.ParsePKCS1PublicKey(block.Bytes)
		case "CERTIFICATE":
			c, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, err
			}
			return c.PublicKey, nil
		}
	}
}

// ParseJWK reads a key in JWK form (RFC 7517), also accepting UAA's
// {"kty":"MAC","value":...} keys.
func ParseJWK(m map[string]any) (any, error) {
	str := func(k string) string { s, _ := m[k].(string); return s }
	num := func(k string) (*big.Int, error) {
		b, err := b64(str(k))
		if err != nil || len(b) == 0 {
			return nil, fmt.Errorf("fields_missing_for_kty")
		}
		return new(big.Int).SetBytes(b), nil
	}
	switch str("kty") {
	case "RSA":
		n, err := num("n")
		if err != nil {
			return nil, err
		}
		e, err := num("e")
		if err != nil {
			return nil, err
		}
		return &rsa.PublicKey{N: n, E: int(e.Int64())}, nil
	case "EC":
		var curve elliptic.Curve
		switch str("crv") {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, errors.New("unsupported curve")
		}
		x, err := num("x")
		if err != nil {
			return nil, err
		}
		y, err := num("y")
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil
	case "OKP":
		x, err := b64(str("x"))
		if err != nil || str("crv") != "Ed25519" || len(x) != ed25519.PublicKeySize {
			return nil, errors.New("fields_missing_for_kty")
		}
		return ed25519.PublicKey(x), nil
	case "oct":
		k, err := b64(str("k"))
		if err != nil {
			return nil, errors.New("fields_missing_for_kty")
		}
		return k, nil
	case "MAC":
		v := str("value")
		if v == "" {
			return nil, errors.New("fields_missing_for_kty")
		}
		return []byte(v), nil
	case "":
		return nil, errors.New("no_kty")
	}
	return nil, errors.New("unknown_kty")
}
