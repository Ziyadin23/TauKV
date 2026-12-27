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
	"testing"
	"time"

	taukv "github.com/Ziyadin23/TauKV"
)

func TestParseSync(t *testing.T) {
	tests := []struct {
		in      string
		want    taukv.SyncMode
		wantErr bool
	}{
		{"always", taukv.SyncAlways, false},
		{"batch", taukv.SyncBatch, false},
		{"off", taukv.SyncOff, false},
		{"", 0, true},
		{"never", 0, true},
	}
	for _, tc := range tests {
		got, err := parseSync(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("parseSync(%q) err=%v, wantErr=%v", tc.in, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("parseSync(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestResolvePassword(t *testing.T) {
	t.Run("Empty", func(t *testing.T) {
		t.Setenv("TAUKV_PASSWORD", "")
		if got := resolvePassword(""); got != "" {
			t.Fatalf("resolvePassword = %q, want empty", got)
		}
	})
	t.Run("EnvFallback", func(t *testing.T) {
		t.Setenv("TAUKV_PASSWORD", "from-env")
		if got := resolvePassword(""); got != "from-env" {
			t.Fatalf("resolvePassword = %q, want %q", got, "from-env")
		}
	})
	t.Run("FlagOverridesEnv", func(t *testing.T) {
		t.Setenv("TAUKV_PASSWORD", "from-env")
		if got := resolvePassword("from-flag"); got != "from-flag" {
			t.Fatalf("resolvePassword = %q, want %q", got, "from-flag")
		}
	})
}

func writeTestKeyPair(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func TestLoadTLSConfig(t *testing.T) {
	if cfg, err := loadTLSConfig("", ""); err != nil || cfg != nil {
		t.Fatalf("empty paths: got (%v, %v), want (nil, nil)", cfg, err)
	}
	if _, err := loadTLSConfig("only-cert.pem", ""); err == nil {
		t.Fatal("expected error when only -tls-cert is provided")
	}
	if _, err := loadTLSConfig("", "only-key.pem"); err == nil {
		t.Fatal("expected error when only -tls-key is provided")
	}
	if _, err := loadTLSConfig("/nonexistent/cert.pem", "/nonexistent/key.pem"); err == nil {
		t.Fatal("expected error for missing TLS files")
	}

	certPath, keyPath := writeTestKeyPair(t)
	cfg, err := loadTLSConfig(certPath, keyPath)
	if err != nil {
		t.Fatalf("loadTLSConfig valid pair: %v", err)
	}
	if cfg == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("expected 1 certificate, got %+v", cfg)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %x, want TLS 1.2 (%x)", cfg.MinVersion, tls.VersionTLS12)
	}
}
