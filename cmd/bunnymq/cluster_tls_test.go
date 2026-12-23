package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/config"
)

// writeCert writes a self-signed certificate and its key, which is its own CA.
func writeCert(t *testing.T, dir string) (cert, key string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "node"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	cert, key = filepath.Join(dir, "node.pem"), filepath.Join(dir, "node.key")
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}), 0o600); err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func TestBuildClusterTLS(t *testing.T) {
	dir := t.TempDir()
	cert, key := writeCert(t, dir)

	if tc, err := buildClusterTLS(&config.Config{}); tc != nil || err != nil {
		t.Fatalf("off: %v %v", tc, err)
	}

	// It refuses to run without a CA: links that do not check the peer are
	// not worth the name.
	_, err := buildClusterTLS(&config.Config{ClusterTLS: true, ClusterTLSCert: cert, ClusterTLSKey: key})
	if err == nil || !strings.Contains(err.Error(), "cluster_tls_ca") {
		t.Fatalf("no CA: %v", err)
	}
	_, err = buildClusterTLS(&config.Config{ClusterTLS: true, ClusterTLSCA: cert})
	if err == nil || !strings.Contains(err.Error(), "cluster_tls_cert") {
		t.Fatalf("no certificate: %v", err)
	}
	empty := filepath.Join(dir, "empty.pem")
	if err := os.WriteFile(empty, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = buildClusterTLS(&config.Config{ClusterTLS: true, ClusterTLSCert: cert, ClusterTLSKey: key, ClusterTLSCA: empty}); err == nil {
		t.Fatal("a CA file without certificates")
	}

	tc, err := buildClusterTLS(&config.Config{ClusterTLS: true, ClusterTLSCert: cert, ClusterTLSKey: key, ClusterTLSCA: cert})
	if err != nil {
		t.Fatal(err)
	}
	if tc.ClientAuth != tls.RequireAndVerifyClientCert || tc.RootCAs == nil || tc.ClientCAs == nil || tc.MinVersion != tls.VersionTLS13 {
		t.Fatalf("not mutual TLS 1.3: %+v", tc)
	}

	// The listener's certificate and key are the default.
	tc, err = buildClusterTLS(&config.Config{ClusterTLS: true, TLSCert: cert, TLSKey: key, ClusterTLSCA: cert})
	if err != nil || len(tc.Certificates) != 1 {
		t.Fatalf("defaults: %v", err)
	}
}
