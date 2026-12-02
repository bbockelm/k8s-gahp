package backend

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	corev1 "k8s.io/api/core/v1"

	"github.com/bbockelm/k8s-gahp/internal/podspec"
)

// The access point trusts a pod's annotations only when they carry a MAC
// made with a key that never leaves the access point. Anyone who can create
// or patch pods in a watched namespace can make a pod with this GAHP's
// labels, but without the key cannot make the GAHP read or write the
// owner's files for it.
//
// The pod MAC covers the namespace, name and UID (assigned by the API
// server, so a MAC is never valid on another pod, even one later created
// under the same name), the job directory and the transfer record. The
// result MAC covers the same pod identity and the result the GAHP recorded
// after collecting the outputs.

// KeyFile is the signing key's name in the state directory.
const KeyFile = "pod-signing.key"

const keySize = 32

// macVersion prefixes every MAC, naming the encoding.
const macVersion = "v1."

var (
	errUnsigned = errors.New("the pod carries no signature from this access point")
	errBadMAC   = errors.New("the pod's annotations fail verification")
)

// loadKey reads the signing key from dir, creating the key (and dir) on
// first use. dir must be the user's own and writable only by them; the key
// must be a regular file only they can read.
func loadKey(dir string) ([]byte, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("state directory: %w", err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("state directory: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("state directory %s is not a directory", dir)
	}
	if err := checkOwner(fi, false); err != nil {
		return nil, fmt.Errorf("state directory %s: %w", dir, err)
	}
	if fi.Mode().Perm()&0o022 != 0 {
		return nil, fmt.Errorf("state directory %s is writable by group or others (mode %v)", dir, fi.Mode().Perm())
	}
	p := filepath.Join(dir, KeyFile)
	key, err := readKey(p)
	if err == nil || !errors.Is(err, fs.ErrNotExist) {
		return key, err
	}
	key = make([]byte, keySize)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	// Write it under a temporary name, then link it into place: a GAHP
	// starting at the same moment either wins or reads the winner's key,
	// never a partial file.
	f, err := os.CreateTemp(dir, ".key-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("creating the signing key: %w", err)
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, err = f.Write(key)
	if err == nil {
		err = f.Chmod(0o600)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, fmt.Errorf("creating the signing key: %w", err)
	}
	if err := os.Link(tmp, p); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return readKey(p)
		}
		return nil, fmt.Errorf("creating the signing key: %w", err)
	}
	return key, nil
}

func readKey(p string) ([]byte, error) {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	switch {
	case !fi.Mode().IsRegular():
		return nil, fmt.Errorf("signing key %s is not a regular file", p)
	case fi.Mode().Perm()&0o077 != 0:
		return nil, fmt.Errorf("signing key %s is readable or writable by others (mode %v)", p, fi.Mode().Perm())
	case fi.Size() != keySize:
		return nil, fmt.Errorf("signing key %s has %d bytes, want %d", p, fi.Size(), keySize)
	}
	if err := checkOwner(fi, false); err != nil {
		return nil, fmt.Errorf("signing key %s: %w", p, err)
	}
	key := make([]byte, keySize)
	if _, err := io.ReadFull(f, key); err != nil {
		return nil, err
	}
	return key, nil
}

// checkOwner requires fi to belong to this process's user, or root when
// rootOK.
func checkOwner(fi fs.FileInfo, rootOK bool) error {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("cannot read the owner")
	}
	if uid := int(st.Uid); uid != os.Getuid() && !(rootOK && uid == 0) {
		return fmt.Errorf("owned by uid %d, not this user (uid %d)", uid, os.Getuid())
	}
	return nil
}

// mac is an HMAC-SHA256 over a length-prefixed encoding of fields.
func mac(key []byte, fields ...string) string {
	h := hmac.New(sha256.New, key)
	var n [8]byte
	for _, f := range fields {
		binary.BigEndian.PutUint64(n[:], uint64(len(f)))
		h.Write(n[:])
		h.Write([]byte(f))
	}
	return macVersion + base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func podMAC(key []byte, p *corev1.Pod) string {
	return mac(key, "k8s-gahp pod", p.Namespace, p.Name, string(p.UID),
		p.Annotations[podspec.AnnotJobDir], p.Annotations[podspec.AnnotTransfer])
}

func resultMAC(key []byte, p *corev1.Pod, result string) string {
	return mac(key, "k8s-gahp result", p.Namespace, p.Name, string(p.UID), result)
}

// verifyPod checks the pod's MAC and, when it has a result, the result's.
func verifyPod(key []byte, p *corev1.Pod) error {
	got, ok := p.Annotations[podspec.AnnotMAC]
	if !ok {
		return errUnsigned
	}
	if !hmac.Equal([]byte(got), []byte(podMAC(key, p))) {
		return errBadMAC
	}
	if res, ok := p.Annotations[podspec.AnnotResult]; ok {
		if !hmac.Equal([]byte(p.Annotations[podspec.AnnotResultMAC]), []byte(resultMAC(key, p, res))) {
			return errBadMAC
		}
	}
	return nil
}

// verify checks pod against this GAHP's key.
func (b *Backend) verify(p *corev1.Pod) error {
	if b.keyErr != nil {
		return b.keyErr
	}
	return verifyPod(b.key, p)
}

// verifiedTransfer is the pod's transfer record, once its MAC checks out.
func (b *Backend) verifiedTransfer(p *corev1.Pod) (podspec.Transfer, error) {
	if err := b.verify(p); err != nil {
		return podspec.Transfer{}, fmt.Errorf("pod %s: %w", key(p.Namespace, p.Name), err)
	}
	return transferOf(p)
}

// unverifiedReason is the hold reason for a pod that fails verification.
func unverifiedReason(ns, name string, err error) string {
	if errors.Is(err, errUnsigned) {
		return "Pod " + key(ns, name) + " carries no signature from this access point's k8s_gahp (k8s_gahp v0.1.0 made none); not trusting it. Remove the job and submit it again"
	}
	return "Pod " + key(ns, name) + "'s annotations fail verification: it was not made by this access point's k8s_gahp, or was changed since; not trusting it"
}
