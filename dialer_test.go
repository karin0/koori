package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"net"
	"testing"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

func compositeKey(t *testing.T) (*ssh.CompositePrivateKey, ssh.Signer) {
	t.Helper()
	key, err := ssh.GenerateCompositeKey(ssh.KeyAlgoMLDSA44Ed25519)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, signer
}

func ed25519Signer(t *testing.T) ssh.Signer {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return signer
}

// compositeDialer returns a dialer that logs in as the returned user key with an
// identity file and trusts only the returned composite host key.
func compositeDialer(t *testing.T) (sshDialer, ssh.PublicKey, ssh.Signer) {
	t.Helper()
	t.Setenv("SSH_AUTH_SOCK", "")
	dir := t.TempDir()

	userKey, user := compositeKey(t)
	block, err := ssh.MarshalPrivateKey(userKey, "")
	if err != nil {
		t.Fatal(err)
	}
	identity := writeFile(t, dir, "id", string(pem.EncodeToMemory(block)))

	_, host := compositeKey(t)
	hostKey, err := loadHostKeyCallback(writeFile(t, dir, "known_hosts", knownhosts.Line([]string{"server"}, host.PublicKey())+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	return sshDialer{user: "koori", identityFile: identity, hostKey: hostKey}, user.PublicKey(), host
}

// handshake connects d as server:22 to an in-process server that presents
// hostKeys and accepts only userKey.
func handshake(t *testing.T, d sshDialer, userKey ssh.PublicKey, hostKeys ...ssh.Signer) error {
	t.Helper()
	cfg, err := d.clientConfig()
	if err != nil {
		t.Fatal(err)
	}
	srv := &ssh.ServerConfig{
		PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if !bytes.Equal(key.Marshal(), userKey.Marshal()) {
				return nil, errors.New("unknown user key")
			}
			return nil, nil
		},
	}
	for _, k := range hostKeys {
		srv.AddHostKey(k)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, chans, reqs, err := ssh.NewServerConn(c, srv)
		if err != nil {
			return
		}
		go ssh.DiscardRequests(reqs)
		for ch := range chans {
			ch.Reject(ssh.Prohibited, "")
		}
	}()

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn, _, _, err := ssh.NewClientConn(c, "server:22", cfg)
	if err != nil {
		c.Close()
		return err
	}
	return conn.Close()
}

func TestSSHDialerUsesCompositeKeys(t *testing.T) {
	d, user, host := compositeDialer(t)
	// The Ed25519 host key is the one OpenSSH and Go would choose by default.
	if err := handshake(t, d, user, ed25519Signer(t), host); err != nil {
		t.Fatal(err)
	}
}

func TestSSHDialerRejectsClassicalHostKeyOfCompositeHost(t *testing.T) {
	d, user, _ := compositeDialer(t)
	var keyErr *knownhosts.KeyError
	if err := handshake(t, d, user, ed25519Signer(t)); !errors.As(err, &keyErr) || len(keyErr.Want) == 0 {
		t.Fatalf("got %v, want a known_hosts key mismatch", err)
	}
}
