// Command kube-migrate-mover is the minimal in-cluster helper used by nativeCopier
// to run the source-side mTLS endpoint, pull with rsync, or scan volume metadata.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

const rsyncVanishedExitCode = 24

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: kube-migrate-mover <serve|sync|meta-scan|verify|inventory|check-mounts|protocol> [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	var err error
	switch os.Args[1] {
	case "protocol", "inventory", "check-mounts":
		err = runInspection(ctx, os.Args[1], os.Args[2:], os.Stdout, "/dev/termination-log")
	case "serve":
		err = runServe(ctx, os.Args[2:])
	case "sync":
		err = runSync(ctx, os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:], "/dev/termination-log")
	case "meta-scan":
		err = runMetaScan(ctx, os.Args[2:], os.Stdout)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			os.Exit(exitErr.ExitCode())
		}
		if errors.Is(err, filesystem.ErrManifestLimit) {
			os.Exit(filesystem.ManifestLimitExitCode)
		}
		fmt.Fprintf(os.Stderr, "kube-migrate-mover %s: %v\n", os.Args[1], err)
		os.Exit(1)
	}
}

// runVerify publishes only a fixed-size summary through the Pod termination message.
func runVerify(ctx context.Context, args []string, resultPath string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	path := fs.String("path", "", "Absolute volume path")
	mode := fs.String("mode", "", "digest or tree")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*mode != "digest" && *mode != "tree") {
		return errors.New("verify requires --path and --mode=digest|tree")
	}
	progress := json.NewEncoder(os.Stderr)
	summary, err := filesystem.ScanWithProgress(ctx, *path, *mode, func(p filesystem.ScanProgress) { _ = progress.Encode(p) })
	if err != nil {
		return err
	}
	data, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	return os.WriteFile(resultPath, data, 0600)
}

func runMetaScan(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("meta-scan", flag.ContinueOnError)
	path := fs.String("path", "", "Absolute volume directory")
	mode := fs.String("mode", "", "meta-manifest or final-meta-manifest")
	encode := fs.Bool("base64", false, "Print the gzip manifest as a single prefixed base64 line")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *path == "" {
		return errors.New("meta-scan requires --path and no positional arguments")
	}
	var scan func(context.Context, string, io.Writer, func(filesystem.ScanProgress)) error
	switch *mode {
	case "meta-manifest":
		scan = filesystem.WriteMetaManifest
	case "final-meta-manifest":
		scan = func(ctx context.Context, path string, out io.Writer, report func(filesystem.ScanProgress)) error {
			if err := checkVolumeMounts(ctx, path); err != nil {
				return err
			}
			if err := filesystem.WriteFinalMetaManifest(ctx, path, out, report); err != nil {
				return err
			}
			return checkVolumeMounts(ctx, path)
		}
	default:
		return errors.New("--mode must be meta-manifest or final-meta-manifest")
	}
	if !*encode {
		return scan(ctx, *path, out, nil)
	}
	var manifest bytes.Buffer
	if err := scan(ctx, *path, &manifest, nil); err != nil {
		return err
	}
	return writeMetaScanBase64(out, &manifest)
}

func writeMetaScanBase64(out io.Writer, manifest *bytes.Buffer) error {
	// Include the prefix and newline in the log budget and emit no partial record.
	if len(moverproto.MetaScanPrefix)+base64.StdEncoding.EncodedLen(manifest.Len())+1 > moverproto.MetaScanLineLimit {
		return filesystem.ErrManifestLimit
	}
	if _, err := io.WriteString(out, moverproto.MetaScanPrefix); err != nil {
		return err
	}
	encoder := base64.NewEncoder(base64.StdEncoding, out)
	_, err := manifest.WriteTo(encoder)
	if err := errors.Join(err, encoder.Close()); err != nil {
		return err
	}
	_, err = io.WriteString(out, "\n")
	return err
}

func runServe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	port := fs.Int("port", moverproto.DefaultPort, "Source mTLS port")
	tlsDir := fs.String("tls-dir", "/run/km-tls", "Directory containing mounted TLS credentials")
	workDir := fs.String("work-dir", "/run/km-work", "Writable directory for rsyncd configuration")
	rsyncBin := fs.String("rsync-bin", "rsync", "Path to rsync binary")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := prepareWorkDir(*workDir); err != nil {
		return err
	}
	conf := filepath.Join(*workDir, "rsyncd.conf")
	if err := os.WriteFile(conf, []byte(sourceModuleConfig), 0o600); err != nil {
		return fmt.Errorf("write source rsync module: %w", err)
	}
	cfg, err := loadTLSConfig(*tlsDir, moverproto.ServerCertKey, moverproto.ServerKeyKey)
	if err != nil {
		return err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = cfg.RootCAs
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		return err
	}
	return acceptConnections(ctx, listener, func(ctx context.Context, raw net.Conn) {
		if err := serveConnection(ctx, raw, cfg, *rsyncBin, conf); err != nil {
			fmt.Fprintln(os.Stderr, "source rsync:", err)
		}
	})
}

func loadTLSConfig(dir, certFile, keyFile string) (*tls.Config, error) {
	ca, err := os.ReadFile(filepath.Join(dir, moverproto.CACertKey))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid mover CA certificate")
	}
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, certFile), filepath.Join(dir, keyFile))
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{pair}}, nil
}

// Each listener owns its accepted connections until both directions finish.
func acceptConnections(ctx context.Context, listener net.Listener, handle func(context.Context, net.Conn)) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	defer listener.Close()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Go(func() {
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			handle(ctx, conn)
		})
	}
}

func serveConnection(ctx context.Context, raw net.Conn, cfg *tls.Config, binary, conf string) error {
	conn := tls.Server(raw, cfg)
	defer conn.Close()
	handshake, cancel := context.WithTimeout(ctx, 15*time.Second)
	err := conn.HandshakeContext(handshake)
	cancel()
	if err != nil {
		// TCP readiness probes disconnect before completing a handshake.
		return nil
	}
	connCtx, endSession := context.WithCancel(ctx)
	defer endSession()
	cmd := exec.CommandContext(connCtx, binary, "--server", "--daemon", "--config="+conf, ".")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer stdout.Close()
	if err := cmd.Start(); err != nil {
		return err
	}
	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		if _, err := io.Copy(stdin, conn); err != nil {
			endSession()
		}
		_ = stdin.Close()
	}()
	if _, err := io.Copy(conn, stdout); err != nil {
		endSession()
	}
	_ = conn.CloseWrite()
	err = cmd.Wait()
	_ = conn.Close()
	<-inputDone
	return err
}

// The authenticated stream serves only this module.
const sourceModuleConfig = `[source]
    path = /source
    read only = yes
    use chroot = yes
    uid = 0
    gid = 0
    munge symlinks = no
    refuse options = copy-links copy-unsafe-links copy-dirlinks
`

func runSync(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	host := fs.String("host", "", "Source mTLS service host")
	port := fs.Int("port", moverproto.DefaultPort, "Source mTLS port")
	serverName := fs.String("server-name", "", "TLS server name (defaults to host)")
	dest := fs.String("dest", "/dest/", "Local destination path")
	tlsDir := fs.String("tls-dir", "/run/km-tls", "Directory containing mounted TLS credentials")
	workDir := fs.String("work-dir", "/run/km-work", "Writable temporary directory")
	terminationLog := fs.String("termination-log", "/dev/termination-log", "Path to write final summary JSON")
	bwlimit := fs.Int64("bwlimit", 0, "Bandwidth limit in KiB/s (0: unlimited)")
	compress := fs.Bool("compress", false, "Pass --compress (-z) to rsync")
	wholeFile := fs.Bool("whole-file", false, "Pass --whole-file to rsync")
	checksum := fs.Bool("checksum", false, "Pass --checksum to rsync")
	fsyncFlag := fs.Bool("fsync", false, "Pass --fsync to rsync")
	deleteExtra := fs.Bool("delete", false, "Pass --delete to rsync")
	manifestExcludes := fs.Bool("manifest-excludes", false, "Protect the verified files listed in the copy Secret")
	allowVanished := fs.Bool("allow-vanished", false, "Treat rsync exit code 24 (vanished source files during online precopy) as success")
	connectTimeout := fs.Duration("connect-timeout", 2*time.Minute, "Max time waiting for source mTLS TCP readiness")
	rsyncBin := fs.String("rsync-bin", "rsync", "Path to rsync binary")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*host) == "" {
		return errors.New("--host is required")
	}
	if *manifestExcludes && (*checksum || !*deleteExtra || (!*allowVanished && !*fsyncFlag)) {
		return errors.New("--manifest-excludes requires --delete, disallows --checksum, and requires --fsync on a stopped-source copy")
	}
	if err := prepareWorkDir(*workDir); err != nil {
		return err
	}
	cfg, err := loadTLSConfig(*tlsDir, moverproto.ClientCertKey, moverproto.ClientKeyKey)
	if err != nil {
		return err
	}
	cfg.ServerName = *serverName
	if cfg.ServerName == "" {
		cfg.ServerName = *host
	}
	addr := net.JoinHostPort(*host, strconv.Itoa(*port))
	if err := waitTCPReady(ctx, addr, *connectTimeout); err != nil {
		return fmt.Errorf("wait for source mTLS %s: %w", addr, err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	proxyCtx, stopProxy := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := acceptConnections(proxyCtx, listener, func(ctx context.Context, local net.Conn) {
			if err := proxyConnection(ctx, local.(*net.TCPConn), addr, cfg); err != nil {
				fmt.Fprintln(os.Stderr, "mover proxy:", err)
			}
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "mover listener:", err)
		}
	}()
	defer func() { stopProxy(); <-done }()
	localPort := listener.Addr().(*net.TCPAddr).Port
	rsyncArgs := []string{"-aH", "--numeric-ids", "--info=progress2", "--stats", "--port=" + strconv.Itoa(localPort)}
	if *compress {
		rsyncArgs = append(rsyncArgs, "--compress")
	}
	if *bwlimit > 0 {
		rsyncArgs = append(rsyncArgs, "--bwlimit="+strconv.FormatInt(*bwlimit, 10))
	}
	if *wholeFile {
		rsyncArgs = append(rsyncArgs, "--whole-file")
	}
	if *checksum {
		rsyncArgs = append(rsyncArgs, "--checksum")
	}
	if *fsyncFlag {
		rsyncArgs = append(rsyncArgs, "--fsync")
	}
	if *deleteExtra {
		rsyncArgs = append(rsyncArgs, "--delete")
	}
	if *manifestExcludes {
		rsyncArgs = append(rsyncArgs, "--ignore-times", "--from0", "--exclude-from="+filepath.Join(*tlsDir, moverproto.ManifestExcludeKey))
	}
	rsyncArgs = append(rsyncArgs, "rsync://127.0.0.1/source/", *dest)

	started := time.Now()
	cmd := exec.CommandContext(ctx, *rsyncBin, rsyncArgs...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}

	lastBytes, lastPercent, lastEmit := int64(0), -1, time.Time{}
	scanner := bufio.NewScanner(stdout)
	scanner.Split(splitCRorLF)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if ev, ok := moverproto.ParseRsyncProgress2(line); ok {
			ev.ElapsedMs = time.Since(started).Milliseconds()
			lastBytes = ev.Bytes
			if ev.Percent != lastPercent || time.Since(lastEmit) >= 2*time.Second {
				emitEvent(os.Stdout, ev)
				lastPercent = ev.Percent
				lastEmit = time.Now()
			}
		}
	}
	if scanErr := scanner.Err(); scanErr != nil {
		_ = stdout.Close()
		_ = cmd.Wait()
		return scanErr
	}
	if err := cmd.Wait(); err != nil {
		if !isAllowedRsyncError(err, *allowVanished) {
			return err
		}
	}
	summary := moverproto.Event{
		Kind:   moverproto.KindSummary,
		Bytes:  lastBytes,
		SyncMs: time.Since(started).Milliseconds(),
	}
	emitEvent(os.Stdout, summary)
	writeTerminationSummary(*terminationLog, summary)
	return nil
}

func isAllowedRsyncError(err error, allowVanished bool) bool {
	if err == nil {
		return true
	}
	if !allowVanished {
		return false
	}
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr) && exitErr.ExitCode() == rsyncVanishedExitCode
}

func writeTerminationSummary(path string, ev moverproto.Event) {
	if strings.TrimSpace(path) == "" {
		return
	}
	raw, err := ev.Encode()
	if err != nil {
		return
	}
	_ = os.WriteFile(path, append(raw, '\n'), 0o644)
}

func emitEvent(w io.Writer, ev moverproto.Event) {
	raw, err := ev.Encode()
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(w, string(raw))
}

func proxyConnection(ctx context.Context, local *net.TCPConn, addr string, cfg *tls.Config) error {
	remote, err := tls.DialWithDialer(&net.Dialer{Timeout: 15 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		return err
	}
	defer remote.Close()
	stop := context.AfterFunc(ctx, func() { _ = remote.NetConn().Close() })
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(remote, local)
		_ = remote.CloseWrite()
	}()
	_, _ = io.Copy(local, remote)
	_ = local.CloseWrite()
	<-done
	return nil
}

func prepareWorkDir(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("create mover working directory: %w", err)
	}
	// Kubelet may create the emptyDir mount root with mode 0777.
	if err := os.Chmod(path, 0o700); err != nil {
		return fmt.Errorf("restrict mover working directory: %w", err)
	}
	return nil
}

func waitTCPReady(ctx context.Context, addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	delay := 250 * time.Millisecond
	for {
		d := net.Dialer{Timeout: 3 * time.Second}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		if delay < 2*time.Second {
			delay *= 2
		}
	}
}

func splitCRorLF(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	if i := bytes.IndexAny(data, "\r\n"); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}
