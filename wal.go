package egq

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/egdaemon/eg/egq/egqpb"
	"google.golang.org/protobuf/proto"
)

// records are framed as [len u32][crc32c u32][egqpb.Record].
const recordHeader = 8

// MaxRecord is the largest encoded record a log will accept.
const MaxRecord = 64 << 20

var crctable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt indicates a record failed validation.
var ErrCorrupt = errors.New("corrupt record")

type segkey struct {
	window int64
	bucket uint8
}

// path of the log for the bucket of the window: {dir}/w/{ShortID(window)}/{window}.{bucket}.log
func segpath(dir string, k segkey) string {
	return filepath.Join(dir, "w", ShortID(windowID(k.window)), fmt.Sprintf("%d.%d.log", k.window, k.bucket))
}

func parsesegname(name string) (k segkey, ok bool) {
	base, found := strings.CutSuffix(name, ".log")
	if !found {
		return k, false
	}

	w, b, found := strings.Cut(base, ".")
	if !found {
		return k, false
	}

	window, err := strconv.ParseInt(w, 10, 64)
	if err != nil {
		return k, false
	}

	bucket, err := strconv.ParseUint(b, 10, 8)
	if err != nil {
		return k, false
	}

	return segkey{window: window, bucket: uint8(bucket)}, true
}

func encoderecord(r *egqpb.Record) ([]byte, error) {
	// marshal directly after space reserved for the header, avoiding a second copy of the body.
	// sizing the record caches its size for the marshal.
	n := proto.Size(r)
	buf, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(make([]byte, recordHeader, recordHeader+n), r)
	if err != nil {
		return nil, err
	}

	encoded := buf[recordHeader:]
	if len(encoded) > MaxRecord {
		return nil, fmt.Errorf("record of %d bytes exceeds the maximum of %d", len(encoded), MaxRecord)
	}

	binary.BigEndian.PutUint32(buf[0:4], uint32(len(encoded)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(encoded, crctable))
	return buf, nil
}

// readrecord at the offset, returning the record and its total encoded size.
func readrecord(r io.ReaderAt, offset int64) (*egqpb.Record, int64, error) {
	var header [recordHeader]byte
	if _, err := r.ReadAt(header[:], offset); err != nil {
		return nil, 0, err
	}

	n := binary.BigEndian.Uint32(header[0:4])
	if n > MaxRecord {
		return nil, 0, fmt.Errorf("%w: length %d at offset %d", ErrCorrupt, n, offset)
	}

	encoded := make([]byte, n)
	if _, err := r.ReadAt(encoded, offset+recordHeader); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, 0, io.ErrUnexpectedEOF
		}
		return nil, 0, err
	}

	if crc32.Checksum(encoded, crctable) != binary.BigEndian.Uint32(header[4:8]) {
		return nil, 0, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorrupt, offset)
	}

	rec := &egqpb.Record{}
	if err := proto.Unmarshal(encoded, rec); err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrCorrupt, err)
	}

	return rec, recordHeader + int64(n), nil
}

// recover the log at path, truncating any torn record at its tail. returns the size of the
// valid portion and the timestamp of the last record.
func recoverlog(path string) (size int64, last int64, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}

	for size < info.Size() {
		rec, n, err := readrecord(f, size)
		if err != nil {
			break
		}

		size += n
		last = max(last, rec.TsNs)
	}

	if size == info.Size() {
		return size, last, nil
	}

	if err := f.Truncate(size); err != nil {
		return 0, 0, err
	}

	return size, last, f.Sync()
}

// scansegments of the topic directory, returning the size of every log.
func scansegments(dir string) (map[segkey]int64, error) {
	sizes := make(map[segkey]int64)
	err := filepath.WalkDir(filepath.Join(dir, "w"), func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}

		if d.IsDir() {
			return nil
		}

		k, ok := parsesegname(d.Name())
		if !ok {
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}

		sizes[k] = info.Size()
		return nil
	})

	return sizes, err
}
