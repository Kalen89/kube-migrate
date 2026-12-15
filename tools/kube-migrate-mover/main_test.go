package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/stretchr/testify/require"
)

func TestMoverBuildContextAllowsFilesystemPackage(t *testing.T) {
	data, err := os.ReadFile("Dockerfile.dockerignore")
	require.NoError(t, err)
	rules := strings.Split(string(data), "\n")
	require.Contains(t, rules, "!internal/filesystem/")
	require.Contains(t, rules, "!internal/filesystem/**")
}

func TestMetaScanBase64OutputBudget(t *testing.T) {
	const limit = 8 << 20
	maxRawBytes := (limit - len(moverproto.MetaScanPrefix) - 1) / 4 * 3
	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "largest fitting record", size: maxRawBytes},
		{name: "one byte over the budget", size: maxRawBytes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			err := writeMetaScanBase64(&out, bytes.NewBuffer(make([]byte, tc.size)))
			if tc.size > maxRawBytes {
				require.ErrorIs(t, err, filesystem.ErrManifestLimit)
				require.Zero(t, out.Len())
				return
			}
			require.NoError(t, err)
			require.Equal(t, len(moverproto.MetaScanPrefix)+base64.StdEncoding.EncodedLen(tc.size)+1, out.Len())
			require.LessOrEqual(t, out.Len(), limit)
		})
	}
}

func TestSyncRejectsIncompatibleManifestFlags(t *testing.T) {
	for _, flags := range [][]string{
		{"--delete"}, // Stopped copies require fsync.
		{"--allow-vanished"},
		{"--delete", "--fsync", "--checksum"},
		{"--allow-vanished", "--delete", "--checksum"},
	} {
		t.Run(strings.Join(flags, " "), func(t *testing.T) {
			args := append([]string{"--host", "source.test", "--manifest-excludes"}, flags...)
			require.ErrorContains(t, runSync(t.Context(), args), "--manifest-excludes requires --delete")
		})
	}
}

func TestSourceModuleIsChrootedAndReadOnly(t *testing.T) {
	require.Contains(t, sourceModuleConfig, "path = /source")
	require.Contains(t, sourceModuleConfig, "read only = yes")
	require.Contains(t, sourceModuleConfig, "use chroot = yes")
	require.Contains(t, sourceModuleConfig, "munge symlinks = no")
}

func TestPrepareWorkDirRestrictsExistingEmptyDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o777))
	require.NoError(t, prepareWorkDir(dir))
	info, err := os.Stat(dir)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
}

// TestMain lets the mover launch this executable as rsync without depending
// on a system rsync installation or shell utilities.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "fake-rsync" {
		if code := os.Getenv("KM_TEST_RSYNC_EXIT"); code != "" {
			// Output may reach 100% before rsync reports a partial transfer.
			fmt.Print("  512  50%  1.00kB/s  0:00:01\r  1,024  100%  1.00kB/s  0:00:00")
			status, err := strconv.Atoi(code)
			if err != nil {
				panic(err)
			}
			os.Exit(status)
		}
		if err := fakeRsync(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestSyncOnlyToleratesVanishedFilesDuringPrecopy(t *testing.T) {
	dir := testTLSDir(t)
	exe, err := os.Executable()
	require.NoError(t, err)
	bin := filepath.Join(t.TempDir(), "fake-rsync")
	require.NoError(t, os.Symlink(exe, bin))
	for _, tc := range []struct {
		name            string
		code            int
		online, success bool
	}{
		{"precopy-vanished", 24, true, true},
		{"final-vanished", 24, false, false},
		{"precopy-partial-transfer", 23, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Only the TCP readiness check runs before the simulated rsync exits.
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			defer listener.Close()
			t.Setenv("KM_TEST_RSYNC_EXIT", strconv.Itoa(tc.code))
			work := t.TempDir()
			summary := filepath.Join(work, "summary")
			args := []string{
				"--host=127.0.0.1", "--port=" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port),
				"--tls-dir=" + dir, "--work-dir=" + work, "--rsync-bin=" + bin,
				"--termination-log=" + summary, "--dest=" + t.TempDir(),
			}
			if tc.online {
				args = append(args, "--allow-vanished")
			}
			err = runSync(t.Context(), args)
			if !tc.success {
				require.ErrorContains(t, err, "exit status "+strconv.Itoa(tc.code))
				require.NoFileExists(t, summary)
				return
			}
			require.NoError(t, err)
			raw, err := os.ReadFile(summary)
			require.NoError(t, err)
			event, ok := moverproto.ParseLine(string(raw))
			require.True(t, ok)
			require.Equal(t, moverproto.KindSummary, event.Kind)
			require.Equal(t, int64(1024), event.Bytes)
		})
	}
}

func fakeRsync(args []string) error {
	if slices.Contains(args, "--daemon") {
		log, err := os.OpenFile(os.Getenv("KM_TEST_RSYNC_SPAWNS"), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
		if err != nil {
			return err
		}
		_, err = log.WriteString("spawn\n")
		if err := errors.Join(err, log.Close()); err != nil {
			return err
		}
		if !slices.Contains(args, "--server") {
			return fmt.Errorf("missing server argument in %q", args)
		}
		reader := bufio.NewReader(os.Stdin)
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		switch line {
		case "request\n":
		case "request then EOF\n":
			if _, err := reader.ReadByte(); err != io.EOF {
				return fmt.Errorf("expected EOF before reply, got %v", err)
			}
		default:
			return fmt.Errorf("unexpected request %q", line)
		}
		_, err = io.WriteString(os.Stdout, "reply\n")
		return err
	}
	if len(args) < 2 || args[len(args)-2] != "rsync://127.0.0.1/source/" {
		return fmt.Errorf("unexpected rsync arguments %q", args)
	}
	if filter := os.Getenv("KM_TEST_RSYNC_ONLINE_FILTER"); filter != "" {
		for _, flag := range []string{"--delete", "--ignore-times", "--from0", "--exclude-from=" + filter} {
			if !slices.Contains(args, flag) {
				return fmt.Errorf("missing %s in %q", flag, args)
			}
		}
		if slices.Contains(args, "--fsync") || slices.Contains(args, "--checksum") {
			return fmt.Errorf("unexpected offline flags in %q", args)
		}
		data, err := os.ReadFile(filter)
		if err != nil {
			return err
		}
		if string(data) != "/clean\x00" {
			return fmt.Errorf("unexpected filter contents %q", data)
		}
	}
	port := ""
	for _, arg := range args {
		if p, ok := strings.CutPrefix(arg, "--port="); ok {
			port = p
		}
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", port), 3*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	if _, err := io.WriteString(conn, "request then EOF\n"); err != nil {
		return err
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		return err
	}
	reply, err := io.ReadAll(conn)
	if err != nil {
		return err
	}
	if string(reply) != "reply\n" {
		return fmt.Errorf("unexpected reply %q", reply)
	}
	return os.WriteFile(args[len(args)-1], reply, 0o600)
}

func testTLSDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	generate := func() (ed25519.PublicKey, ed25519.PrivateKey) {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		return pub, key
	}
	pub, key := generate()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	writePEM := func(file, kind string, der []byte) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600))
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	require.NoError(t, err)
	writePEM("ca.crt", "CERTIFICATE", der)
	for i, name := range []string{"server", "client"} {
		pub, leafKey := generate()
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)),
			NotBefore:    ca.NotBefore,
			NotAfter:     ca.NotAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if name == "server" {
			cert.DNSNames = []string{"source.test"}
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		} else {
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, key)
		require.NoError(t, err)
		writePEM(name+".crt", "CERTIFICATE", der)
		private, err := x509.MarshalPKCS8PrivateKey(leafKey)
		require.NoError(t, err)
		writePEM(name+".key", "PRIVATE KEY", private)
	}
	return dir
}

func TestMoverMutualTLS(t *testing.T) {
	dir := testTLSDir(t)
	settings := t.TempDir()
	bin := filepath.Join(settings, "fake-rsync")
	exe, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, os.Symlink(exe, bin))
	spawns := filepath.Join(settings, "spawns")
	t.Setenv("KM_TEST_RSYNC_SPAWNS", spawns)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		serveErr = runServe(ctx, []string{"--tls-dir", dir, "--work-dir", settings, "--rsync-bin", bin, "--port", port})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("server did not stop")
		}
	}()
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
		}
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 3*time.Second, 10*time.Millisecond)
	select {
	case <-done:
		t.Fatalf("server stopped during startup: %v", serveErr)
	default:
	}
	root, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(root))
	loadClient := func(dir string) tls.Certificate {
		t.Helper()
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key"))
		require.NoError(t, err)
		return cert
	}
	client := loadClient(dir)
	foreign := loadClient(testTLSDir(t))
	config := &tls.Config{RootCAs: pool, ServerName: "source.test", MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{client}}
	for _, name := range []string{"no client certificate", "foreign client certificate", "TLS 1.2"} {
		t.Run(name, func(t *testing.T) {
			cfg := config.Clone()
			switch name {
			case "no client certificate":
				cfg.Certificates = nil
			case "foreign client certificate":
				cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &foreign, nil }
			case "TLS 1.2":
				cfg.MinVersion = tls.VersionTLS12
				cfg.MaxVersion = tls.VersionTLS12
			}
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, cfg)
			if err == nil {
				defer conn.Close()
				require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
				_, err = io.WriteString(conn, "request\n")
				if err == nil {
					_, err = bufio.NewReader(conn).ReadByte()
				}
			}
			require.Error(t, err)
			var netErr net.Error
			if errors.As(err, &netErr) {
				require.False(t, netErr.Timeout(), "handshake did not reject promptly")
			}
		})
	}
	t.Run("authorized client", func(t *testing.T) {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, config)
		require.NoError(t, err)
		defer conn.Close()
		require.Equal(t, uint16(tls.VersionTLS13), conn.ConnectionState().Version)
		require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
		_, err = io.WriteString(conn, "request\n")
		require.NoError(t, err)
		reply, err := io.ReadAll(conn)
		require.NoError(t, err)
		require.Equal(t, "reply\n", string(reply))
	})
	for _, test := range []struct {
		name        string
		serverName  string
		wantSuccess bool
		online      bool
	}{
		{"sync rejects wrong server identity", "different.test", false, false},
		{"sync through local proxy", "source.test", true, false},
		{"online sync with manifest excludes", "source.test", true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "dest")
			args := []string{
				"--host", "127.0.0.1", "--port", port, "--server-name", test.serverName,
				"--tls-dir", dir, "--work-dir", t.TempDir(), "--rsync-bin", bin,
				"--dest", dest, "--termination-log", filepath.Join(settings, "summary"),
				"--connect-timeout", "2s",
			}
			if test.online {
				filter := filepath.Join(dir, moverproto.ManifestExcludeKey)
				require.NoError(t, os.WriteFile(filter, []byte("/clean\x00"), 0o600))
				t.Setenv("KM_TEST_RSYNC_ONLINE_FILTER", filter)
				args = append(args, "--allow-vanished", "--manifest-excludes", "--delete")
			}
			err := runSync(ctx, args)
			if !test.wantSuccess {
				require.Error(t, err)
				require.NoFileExists(t, dest)
				return
			}
			require.NoError(t, err)
			data, err := os.ReadFile(dest)
			require.NoError(t, err)
			require.Equal(t, "reply\n", string(data))
		})
	}
	log, err := os.ReadFile(spawns)
	require.NoError(t, err)
	require.Equal(t, 3, bytes.Count(log, []byte("spawn\n")), "only authenticated transfers may start a daemon")
}
