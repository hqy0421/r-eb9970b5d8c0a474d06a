package journal

// Durable store for the v2 pool occupancy snapshot. The snapshot carries both
// the copied claims and the backfill watermark in one record, so a batch is
// either fully durable with its watermark or not durable at all. The file is
// written with the same write-sync-rename-directory-sync sequence as the
// whole-state snapshot, and is read back before the caller proceeds.

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"leasecanvas/internal/pools"
)

var occupancyMagic = [4]byte{'L', 'C', 'O', '2'}

// EncodeOccupancySnapshot serializes a v2 occupancy snapshot with a CRC frame.
func EncodeOccupancySnapshot(snapshot pools.SnapshotV2) ([]byte, error) {
	if err := snapshot.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.Write(occupancyMagic[:])
	_ = binary.Write(&out, binary.BigEndian, uint64(len(payload)))
	_ = binary.Write(&out, binary.BigEndian, crc32.ChecksumIEEE(payload))
	out.Write(payload)
	return out.Bytes(), nil
}

// WriteOccupancySnapshot persists a v2 occupancy snapshot atomically. On
// return the file holds either the previous complete snapshot or the new one,
// never a torn mix of claims and watermark.
func WriteOccupancySnapshot(path string, snapshot pools.SnapshotV2) error {
	encoded, err := EncodeOccupancySnapshot(snapshot)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".leasecanvas-occupancy-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	ok = true
	return nil
}

// ReadOccupancySnapshot reads and validates a v2 occupancy snapshot.
func ReadOccupancySnapshot(path string) (pools.SnapshotV2, error) {
	f, err := os.Open(path)
	if err != nil {
		return pools.SnapshotV2{}, err
	}
	defer f.Close()
	header := make([]byte, 16)
	if _, err := io.ReadFull(f, header); err != nil {
		return pools.SnapshotV2{}, fmt.Errorf("journal: occupancy header: %w", err)
	}
	if !bytes.Equal(header[:4], occupancyMagic[:]) {
		return pools.SnapshotV2{}, errors.New("journal: invalid occupancy magic")
	}
	length := binary.BigEndian.Uint64(header[4:12])
	if length == 0 || length > 256*1024*1024 {
		return pools.SnapshotV2{}, fmt.Errorf("journal: invalid occupancy length %d", length)
	}
	want := binary.BigEndian.Uint32(header[12:16])
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(f, payload); err != nil {
		return pools.SnapshotV2{}, fmt.Errorf("journal: occupancy payload: %w", err)
	}
	var extra [1]byte
	if n, _ := f.Read(extra[:]); n != 0 {
		return pools.SnapshotV2{}, errors.New("journal: trailing occupancy bytes")
	}
	if got := crc32.ChecksumIEEE(payload); got != want {
		return pools.SnapshotV2{}, fmt.Errorf("journal: occupancy checksum %08x, expected %08x", got, want)
	}
	var snapshot pools.SnapshotV2
	if err := json.Unmarshal(payload, &snapshot); err != nil {
		return pools.SnapshotV2{}, err
	}
	if err := snapshot.Validate(); err != nil {
		return pools.SnapshotV2{}, err
	}
	return snapshot, nil
}
