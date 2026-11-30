package disk

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
)

var _ Disk = (*sftpDisk)(nil)

type sftpDisk struct {
	url  *url.URL
	mu   sync.Mutex
	conn *sftpConnection
}

type sftpConnection struct {
	client *sftp.Client
	ssh    *ssh.Client
	done   chan struct{}
}

type sftpEntry struct {
	os.FileInfo
}

func (f sftpEntry) IsDir() bool {
	return f.FileInfo.IsDir()
}

func (f sftpEntry) Name() string {
	return f.FileInfo.Name()
}

func newSFTP(path string) (Disk, error) {
	u, err := url.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("failed to parse sftp url: %w", err)
	}

	disk := &sftpDisk{url: u}
	if _, err := disk.getConnection(nil); err != nil {
		return nil, err
	}
	return disk, nil
}

func (l *sftpDisk) getConnection(failed *sftpConnection) (*sftpConnection, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.conn != nil && l.conn != failed {
		select {
		case <-l.conn.done:
		default:
			return l.conn, nil
		}
	}
	if l.conn != nil {
		_ = l.conn.ssh.Close()
		l.conn = nil
	}

	u := l.url
	agentConn, err := dialAgent()
	if err != nil {
		slog.Warn("not using ssh agent", slog.Any("err", err))
	}
	if agentConn != nil {
		defer agentConn.Close()
	}

	conn, err := ssh.Dial("tcp", u.Host, &ssh.ClientConfig{
		User: u.User.Username(),
		Auth: sshAuthMethods(u, agentConn),

		// TODO Somehow use systems hosts file
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to ssh server: %w", err)
	}

	client, err := sftp.NewClient(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("failed to create sftp client: %w", err)
	}

	slog.Info("logged into sftp")

	current := &sftpConnection{client: client, ssh: conn, done: make(chan struct{})}
	l.conn = current
	go func() {
		_ = current.client.Wait()
		close(current.done)
		_ = current.ssh.Close()
	}()
	return current, nil
}

// Retry read-only operations once if the connection drops after it was acquired.
func sftpRead[T any](l *sftpDisk, read func(*sftp.Client) (T, error)) (T, error) {
	var zero T
	conn, err := l.getConnection(nil)
	if err != nil {
		return zero, err
	}
	result, err := read(conn.client)
	if !errors.Is(err, sftp.ErrSSHFxConnectionLost) && !errors.Is(err, sftp.ErrSSHFxNoConnection) {
		return result, err
	}
	conn, err = l.getConnection(conn)
	if err != nil {
		return zero, err
	}
	return read(conn.client)
}

func (l *sftpDisk) Exists(path string) (bool, error) {
	slog.Debug("checking if file exists", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	info, err := sftpRead(l, func(client *sftp.Client) (os.FileInfo, error) {
		return client.Stat(clean(path))
	})
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to check if file exists: %w", err)
	}
	return info != nil, nil
}

func (l *sftpDisk) Read(path string) ([]byte, error) {
	slog.Debug("reading file", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	return sftpRead(l, func(client *sftp.Client) ([]byte, error) {
		file, err := client.Open(clean(path))
		if err != nil {
			return nil, fmt.Errorf("failed to retrieve path: %w", err)
		}
		defer file.Close()

		data, err := io.ReadAll(file)
		if err != nil {
			return nil, fmt.Errorf("failed to read file: %w", err)
		}
		return data, nil
	})
}

func (l *sftpDisk) Write(path string, data []byte) error {
	slog.Debug("writing to file", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	conn, err := l.getConnection(nil)
	if err != nil {
		return err
	}
	file, err := conn.client.Create(clean(path))
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	if _, err := io.Copy(file, bytes.NewReader(data)); err != nil {
		_ = file.Close()
		return fmt.Errorf("failed to write file: %w", err)
	}
	return file.Close()
}

func (l *sftpDisk) Remove(path string) error {
	slog.Debug("deleting path", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	conn, err := l.getConnection(nil)
	if err != nil {
		return err
	}
	if err := conn.client.Remove(clean(path)); err != nil {
		if err := conn.client.RemoveAll(clean(path)); err != nil {
			return fmt.Errorf("failed to delete path: %w", err)
		}
	}
	return nil
}

func (l *sftpDisk) MkDir(path string) error {
	slog.Debug("making directory", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	conn, err := l.getConnection(nil)
	if err != nil {
		return err
	}
	if err := conn.client.MkdirAll(clean(path)); err != nil {
		return fmt.Errorf("failed to make directory: %w", err)
	}
	return nil
}

func (l *sftpDisk) ReadDir(path string) ([]Entry, error) {
	slog.Debug("reading directory", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	dir, err := sftpRead(l, func(client *sftp.Client) ([]os.FileInfo, error) {
		return client.ReadDir(clean(path))
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list files in directory: %w", err)
	}
	entries := make([]Entry, len(dir))
	for i, entry := range dir {
		entries[i] = sftpEntry{FileInfo: entry}
	}
	return entries, nil
}

func (l *sftpDisk) Open(path string, _ int) (io.WriteCloser, error) {
	slog.Debug("opening for writing", slog.String("path", clean(path)), slog.String("schema", "sftp"))
	conn, err := l.getConnection(nil)
	if err != nil {
		return nil, err
	}
	file, err := conn.client.Create(clean(path))
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	return file, nil
}

// defaultKeyFiles are the private keys tried from ~/.ssh, in the order ssh tries them
var defaultKeyFiles = []string{"id_ed25519", "id_ecdsa", "id_rsa"}

// sshAuthMethods returns the auth methods for u: the password in the url if there is one,
// then public keys from the agent (if agentConn is not nil) and from the default key files
func sshAuthMethods(u *url.URL, agentConn io.ReadWriter) []ssh.AuthMethod {
	var auth []ssh.AuthMethod
	if password, ok := u.User.Password(); ok {
		auth = append(auth, ssh.Password(password))
	}

	var agentClient agent.ExtendedAgent
	if agentConn != nil {
		agentClient = agent.NewClient(agentConn)
	}
	fileSigners := loadDefaultKeys()

	// ssh tries each auth method name only once, so agent and file keys have to share one publickey method
	return append(auth, ssh.PublicKeysCallback(func() ([]ssh.Signer, error) {
		var signers []ssh.Signer
		if agentClient != nil {
			agentSigners, err := agentClient.Signers()
			if err != nil {
				slog.Warn("failed to list ssh agent keys", slog.Any("err", err))
			}
			signers = append(signers, agentSigners...)
		}
		return dedupeSigners(append(signers, fileSigners...)), nil
	}))
}

// loadDefaultKeys returns signers for the unencrypted default key files in ~/.ssh
func loadDefaultKeys() []ssh.Signer {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil
	}

	signers := make([]ssh.Signer, 0, len(defaultKeyFiles))
	for _, name := range defaultKeyFiles {
		keyPath := filepath.Join(home, ".ssh", name)
		pem, err := os.ReadFile(keyPath)
		if err != nil {
			continue
		}

		signer, err := ssh.ParsePrivateKey(pem)
		if err != nil {
			var missing *ssh.PassphraseMissingError
			if errors.As(err, &missing) {
				slog.Info("skipping passphrase-protected ssh key, add it to the ssh agent to use it", slog.String("path", keyPath))
			} else {
				slog.Warn("failed to parse ssh key", slog.String("path", keyPath), slog.Any("err", err))
			}
			continue
		}
		signers = append(signers, signer)
	}
	return signers
}

// dedupeSigners drops repeated keys, so a key that is both in the agent and on disk
// only counts once against the server's MaxAuthTries
func dedupeSigners(signers []ssh.Signer) []ssh.Signer {
	seen := make(map[string]bool, len(signers))
	unique := signers[:0]
	for _, s := range signers {
		key := string(s.PublicKey().Marshal())
		if seen[key] {
			continue
		}
		seen[key] = true
		unique = append(unique, s)
	}
	return unique
}
