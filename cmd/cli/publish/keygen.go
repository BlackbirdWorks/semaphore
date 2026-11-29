package publish

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// The modes of the key files: the private key is for its owner only.
const (
	privateKeyMode = 0o600
	publicKeyMode  = 0o644
)

// KeygenCmd creates a key pair for manifest signing.
type KeygenCmd struct {
	PrivateKey string `help:"${helpKeygenPrivate}" name:"private-key" required:"true"`
	PublicKey  string `help:"${helpKeygenPublic}"  name:"public-key"`
}

// Help returns the detailed description of publish keygen for kong's help output.
func (KeygenCmd) Help() string {
	return `Creates an ed25519 key pair. The private key is written to --private-key as PEM (PKCS#8) with mode 0600, and is
never printed; the public key (PEM, PKIX) goes to --public-key, and is what a relay lists under
controlPlane.manifest.signatures.keys. Neither file is overwritten: an existing file is an error. Use the private key
with publish --signing-key-id and --signing-key-file.`
}

// Run creates the key pair.
func (k KeygenCmd) Run(_ context.Context, parent *Cmd, streams *helper.Streams, _ *Deps) error {
	err := checkOutput(parent.Output)
	if err == nil {
		err = k.generate(parent.Output, streams.Stdout, rand.Reader)
	}

	if err != nil {
		err = withCode(err)
	}

	repErr := helper.ReportJSONError(streams.Stdout, parent.Output == outputJSON, errorDetails, err)
	if repErr != nil {
		return fmt.Errorf("%w", repErr)
	}

	return nil
}

func (k KeygenCmd) generate(format string, out io.Writer, random io.Reader) error {
	publicPath := k.PublicKey
	if publicPath == "" {
		publicPath = k.PrivateKey + ".pub"
	}

	if publicPath == k.PrivateKey {
		return fmt.Errorf("%w: --private-key and --public-key are the same file", helper.ErrUsage)
	}

	pub, priv, err := manifestsig.GenerateKey(random)
	if err != nil {
		return fmt.Errorf("keygen: %w", err)
	}

	privatePEM, err := manifestsig.EncodePrivateKey(priv)
	if err != nil {
		return fmt.Errorf("keygen: %w", err)
	}

	publicPEM, err := manifestsig.EncodePublicKey(pub)
	if err != nil {
		return fmt.Errorf("keygen: %w", err)
	}

	err = createNew(k.PrivateKey, privatePEM, privateKeyMode)
	if err != nil {
		return err
	}

	err = createNew(publicPath, publicPEM, publicKeyMode)
	if err != nil {
		// the pair is made whole or not at all: a private key without its public key is not left behind (it was
		// created just now, so it is ours to remove)
		_ = os.Remove(k.PrivateKey)

		return err
	}

	if format == outputJSON {
		return writeJSON(out, jsonKeygen{PrivateKeyFile: k.PrivateKey, PublicKeyFile: publicPath})
	}

	printer := &lineWriter{out: out}
	printer.printf("wrote the private key to %s (mode 0600); it is never printed", k.PrivateKey)
	printer.printf("wrote the public key to %s; list it under controlPlane.manifest.signatures.keys", publicPath)

	return printer.err
}

// jsonKeygen is the JSON output of publish keygen: the paths, never a key.
type jsonKeygen struct {
	PrivateKeyFile string `json:"privateKeyFile"`
	PublicKeyFile  string `json:"publicKeyFile"`
}

// createNew writes a file that does not exist yet, with the mode (before the umask).
func createNew(path string, data []byte, mode os.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("keygen: %w", err)
	}

	_, err = file.Write(data)
	if err != nil {
		_ = file.Close()
		_ = os.Remove(path)

		return fmt.Errorf("keygen: write %s: %w", path, err)
	}

	err = file.Close()
	if err != nil {
		_ = os.Remove(path)

		return fmt.Errorf("keygen: close %s: %w", path, err)
	}

	return nil
}
