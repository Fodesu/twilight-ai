// Package localtls manages the private certificate authority for local RPC.
package localtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	caLifetime     = 10 * 365 * 24 * time.Hour
	serverLifetime = 90 * 24 * time.Hour
	renewBefore    = 30 * 24 * time.Hour
)

// Files names the certificates and server key under one configuration directory.
type Files struct {
	CA          string
	Certificate string
	PrivateKey  string
}

// CAPath returns the trust anchor shared with the local client.
func CAPath(configPath string) string {
	return filepath.Join(filepath.Dir(configPath), "tls", "ca.pem")
}

// Ensure creates or renews the local CA and server certificate.
func Ensure(configPath string) (Files, error) {
	dir := filepath.Dir(CAPath(configPath))
	if err := os.MkdirAll(dir, 0700); err != nil {
		return Files{}, err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return Files{}, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".ensure.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return Files{}, err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return Files{}, err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	files := Files{
		CA:          filepath.Join(dir, "ca.pem"),
		Certificate: filepath.Join(dir, "server.pem"),
		PrivateKey:  filepath.Join(dir, "server-key.pem"),
	}
	if err := ensureAt(files, time.Now()); err != nil {
		return Files{}, err
	}
	return files, nil
}

// HTTPClient trusts only the private CA used by the local daemon.
func HTTPClient(caPath string) (*http.Client, error) {
	raw, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(raw) {
		return nil, errors.New("local CA contains no certificates")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return &http.Client{Transport: transport}, nil
}

func ensureAt(files Files, now time.Time) error {
	ca, caKey, err := readCA(files.CA, filepath.Join(filepath.Dir(files.CA), "ca-key.pem"))
	if err != nil || !ca.IsCA || now.Before(ca.NotBefore) || now.Add(renewBefore).After(ca.NotAfter) {
		ca, caKey, err = createCA(now)
		if err != nil {
			return err
		}
		if err := writeKeyAndCertificate(filepath.Join(filepath.Dir(files.CA), "ca-key.pem"), files.CA, caKey, ca); err != nil {
			return err
		}
	}
	if pair, err := tls.LoadX509KeyPair(files.Certificate, files.PrivateKey); err == nil {
		leaf, err := x509.ParseCertificate(pair.Certificate[0])
		if err == nil && validServerCertificate(leaf, ca, now) {
			return nil
		}
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, err := serialNumber()
	if err != nil {
		return err
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "Twilight local agent"},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     now.Add(serverLifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		return err
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return err
	}
	return writeKeyAndCertificate(files.PrivateKey, files.Certificate, key, certificate)
}

func createCA(now time.Time) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "Twilight local CA"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(caLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	certificate, err := x509.ParseCertificate(der)
	return certificate, key, err
}

func readCA(certPath, keyPath string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	certificate, err := readCertificate(certPath)
	if err != nil {
		return nil, nil, err
	}
	raw, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, nil, errors.New("local CA key is not PEM")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, nil, err
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, nil, errors.New("local CA key is not ECDSA")
	}
	public, ok := certificate.PublicKey.(*ecdsa.PublicKey)
	if !ok || !public.Equal(&key.PublicKey) {
		return nil, nil, errors.New("local CA certificate and key do not match")
	}
	return certificate, key, nil
}

func readCertificate(path string) (*x509.Certificate, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("certificate is not PEM")
	}
	return x509.ParseCertificate(block.Bytes)
}

func validServerCertificate(certificate, ca *x509.Certificate, now time.Time) bool {
	if now.Before(certificate.NotBefore) || now.Add(renewBefore).After(certificate.NotAfter) {
		return false
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := certificate.Verify(x509.VerifyOptions{Roots: roots, DNSName: "localhost", CurrentTime: now}); err != nil {
		return false
	}
	for _, ip := range []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")} {
		found := false
		for _, candidate := range certificate.IPAddresses {
			found = found || candidate.Equal(ip)
		}
		if !found {
			return false
		}
	}
	return true
}

func serialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

func writeKeyAndCertificate(keyPath, certPath string, key *ecdsa.PrivateKey, certificate *x509.Certificate) error {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err := writeAtomic(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		return err
	}
	return writeAtomic(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}), 0644)
}

func writeAtomic(path string, raw []byte, mode os.FileMode) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".tls-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if err := file.Chmod(mode); err != nil {
		file.Close()
		return err
	}
	if _, err := file.Write(raw); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("publish %s: %w", filepath.Base(path), err)
	}
	return nil
}
