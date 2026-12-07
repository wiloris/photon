package attach

// AES256GCMProfile names the existing nonce || ciphertext || tag encoding.
// It is not a promise made by arbitrary ports.Crypto implementations.
const AES256GCMProfile = "attach-v1-aes256gcm"

// ValidateAES256GCM validates the wire profile before any IO or allocation.
// maxCipherBytes is a required caller budget, not a server-supplied length.
func (d Descriptor) ValidateAES256GCM(maxCipherBytes uint64) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if len(d.Key) != 32 || maxCipherBytes == 0 || d.CipherSize > maxCipherBytes ||
		d.CipherSize != uint64(d.Chunks)*(uint64(d.ChunkSize)+32) {
		return ErrDescriptor
	}
	return nil
}

// AES256GCMSize returns the padded ciphertext size without allocating. Empty
// sources still produce one authenticated, padded chunk.
func AES256GCMSize(size uint64, chunkSize uint32) (uint64, error) {
	if chunkSize == 0 || chunkSize > MaxChunkSize {
		return 0, ErrDescriptor
	}
	chunks := size / uint64(chunkSize)
	if size%uint64(chunkSize) != 0 {
		chunks++
	}
	if chunks == 0 {
		chunks = 1
	}
	if chunks > MaxChunks {
		return 0, ErrDescriptor
	}
	return chunks * (uint64(chunkSize) + 32), nil
}
