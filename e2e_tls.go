//go:build e2e

/*
 * Copyright 2025 - 2026 Zigflow authors <https://github.com/zigflow/zigflow/graphs/contributors>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
)

// The example mock supplies SSL_CERT_FILE. Go's macOS verifier does not read
// that variable, so the e2e binary explicitly trusts that CA on every platform.
// This file is excluded from production builds; TLS verification stays enabled.
func init() {
	filename := os.Getenv("SSL_CERT_FILE")
	if filename == "" {
		return
	}
	file, err := os.OpenInRoot(filepath.Dir(filename), filepath.Base(filename))
	if err != nil {
		log.Fatalf("open e2e CA: %v", err)
	}
	pem, err := io.ReadAll(file)
	closeErr := file.Close()
	if closeErr != nil {
		log.Fatalf("close e2e CA: %v", closeErr)
	}
	if err != nil {
		log.Fatalf("read e2e CA: %v", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		log.Fatalf("load system roots: %v", err)
	}
	if !roots.AppendCertsFromPEM(pem) {
		log.Fatal("e2e CA contains no certificates")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	http.DefaultTransport = transport
}
