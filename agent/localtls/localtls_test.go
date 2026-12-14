package localtls

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestEnsureServesHTTPSAndReusesCertificates(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "config.json")
	files, err := Ensure(configPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{files.CA, files.Certificate, files.PrivateKey, filepath.Join(filepath.Dir(files.CA), "ca-key.pem")} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{files.PrivateKey, filepath.Join(filepath.Dir(files.CA), "ca-key.pem")} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0600 {
			t.Fatalf("private key mode %s = %v", path, info.Mode())
		}
	}
	pair, err := tls.LoadX509KeyPair(files.Certificate, files.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	ca, err := readCertificate(files.CA)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	for _, name := range []string{"localhost", "127.0.0.1", "::1"} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: name}); err != nil {
			t.Fatalf("verify %s: %v", name, err)
		}
	}
	before, err := os.ReadFile(files.Certificate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Ensure(configPath); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(files.Certificate)
	if err != nil || string(before) != string(after) {
		t.Fatal("second Ensure replaced a valid certificate")
	}

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ready"))
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()
	client, err := HTTPClient(files.CA)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("HTTPS status = %s", response.Status)
	}
}
