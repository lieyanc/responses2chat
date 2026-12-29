package toolbridge

import (
	"container/list"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"

	"github.com/klauspost/compress/zstd"
)

// The spill file belongs to this process. Unlink it before writing any
// conversation data, so even a SIGKILL leaves no cache to recover or clean up.
func openSpillFile(dir string) (*os.File, error) {
	if dir == "" {
		dir = "."
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	flags := os.O_RDWR | os.O_CREATE | os.O_EXCL
	if runtime.GOOS == "windows" {
		flags |= 0x04000000 // FILE_FLAG_DELETE_ON_CLOSE
	}
	f, err := os.OpenFile(filepath.Join(dir, ".r2c-session-"+rand.Text()), flags, 0o600)
	if err != nil {
		return nil, err
	}
	if runtime.GOOS != "windows" {
		if err := os.Remove(f.Name()); err != nil {
			f.Close()
			return nil, err
		}
	}
	return f, nil
}

// Large records use whole pages. Small records share a page with slots
// of the same size (256, 512, 1024 or 2048 bytes). Only non-full pages
// need to be linked in the allocator. A slot belongs to exactly one block.
const (
	pageSize = 4 << 10
	minSlot  = 256
)

type smallPage struct {
	base    int64
	free    uint16
	partial *list.Element
}

type diskSlot struct {
	offsets []int64
	small   *smallPage
	length  int
}

type spillFile struct {
	file    *os.File
	limit   int64
	next    int64
	free    []int64
	partial [4]list.List
	encoder *zstd.Encoder
	decoder *zstd.Decoder
	scratch []byte
}

func (d *spillFile) open(dir string, limit int64) error {
	f, err := openSpillFile(dir)
	if err != nil {
		return err
	}
	d.encoder, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true),
		zstd.WithWindowSize(blockSize), zstd.WithEncoderCRC(false))
	if err != nil {
		f.Close()
		return err
	}
	d.decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(blockSize), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		d.encoder.Close()
		f.Close()
		return err
	}
	d.file, d.limit = f, limit
	return nil
}

func (d *spillFile) close() error {
	if d.file == nil {
		return nil
	}
	d.encoder.Close()
	d.decoder.Close()
	err := d.file.Close()
	*d = spillFile{}
	return err
}

func (d *spillFile) used() int64 {
	return d.next - int64(len(d.free))*pageSize
}

func diskSize(n int) int {
	if n <= pageSize/2 {
		return max(minSlot, 1<<bits.Len(uint(n-1)))
	}
	return (n + pageSize - 1) / pageSize * pageSize
}

// The writer owns the encoder and its scratch space. SHA-256 is checked
// after decoding. Only compress when the result saves a slot or a page.
func (d *spillFile) pack(data []byte) []byte {
	if len(data) > minSlot {
		d.scratch = d.encoder.EncodeAll(data, d.scratch[:0])
		if diskSize(len(d.scratch)) < diskSize(len(data)) {
			return d.scratch
		}
	}
	return data
}

func slotClass(size int) int {
	return bits.TrailingZeros(uint(size / minSlot))
}

func (d *spillFile) class(size int) *list.List {
	return &d.partial[slotClass(size)]
}

func (d *spillFile) canFit(length int) bool {
	size := diskSize(length)
	if size < pageSize {
		if d.class(size).Len() > 0 {
			return true
		}
		size = pageSize
	}
	return int64(size) <= d.limit-d.used()
}

// Reuse released pages before extending the file. The high-water mark
// remains bounded by the disk budget even after many promotions.
func (d *spillFile) takePage() int64 {
	if n := len(d.free); n > 0 {
		offset := d.free[n-1]
		d.free = d.free[:n-1]
		return offset
	}
	offset := d.next
	d.next += pageSize
	return offset
}

func (d *spillFile) allocate(length int) diskSlot {
	size := diskSize(length)
	if size >= pageSize {
		offsets := make([]int64, size/pageSize)
		for i := range offsets {
			offsets[i] = d.takePage()
		}
		return diskSlot{offsets: offsets, length: length}
	}

	class := d.class(size)
	if class.Len() == 0 {
		p := &smallPage{base: d.takePage(), free: uint16(1<<(pageSize/size) - 1)}
		p.partial = class.PushFront(p)
	}
	p := class.Front().Value.(*smallPage)
	offset := p.base + int64(bits.TrailingZeros16(p.free)*size)
	p.free &= p.free - 1
	if p.free == 0 {
		class.Remove(p.partial)
		p.partial = nil
	}
	return diskSlot{offsets: []int64{offset}, small: p, length: length}
}

func (d *spillFile) release(slot diskSlot) {
	if p := slot.small; p != nil {
		size := diskSize(slot.length)
		class := d.class(size)
		if p.free == 0 {
			p.partial = class.PushFront(p)
		}
		p.free |= 1 << ((slot.offsets[0] - p.base) / int64(size))
		if bits.OnesCount16(p.free) == pageSize/size {
			class.Remove(p.partial)
			d.free = append(d.free, p.base)
		}
		return
	}
	for i := len(slot.offsets) - 1; i >= 0; i-- {
		d.free = append(d.free, slot.offsets[i])
	}
}

func (d *spillFile) write(data []byte) (diskSlot, error) {
	if !d.canFit(len(data)) {
		return diskSlot{}, errors.New("session cache disk budget exceeded")
	}
	slot := d.allocate(len(data))
	if err := transferPages(d.file.WriteAt, slot.offsets, data); err != nil {
		d.release(slot)
		return diskSlot{}, err
	}
	return slot, nil
}

func (d *spillFile) read(b *cacheBlock) ([]byte, error) {
	data := make([]byte, b.slot.length)
	if err := transferPages(d.file.ReadAt, b.slot.offsets, data); err != nil {
		return nil, err
	}
	if len(data) < b.size {
		var err error
		data, err = d.decoder.DecodeAll(data, make([]byte, 0, b.size))
		if err != nil {
			return nil, err
		}
	}
	if len(data) != b.size || sha256.Sum256(data) != b.hash {
		return nil, errors.New("session cache block checksum mismatch")
	}
	return data, nil
}

// Group adjacent pages so a full block usually requires one system call.
func transferPages(transfer func([]byte, int64) (int, error), pages []int64, data []byte) error {
	for len(pages) > 0 {
		run := 1
		for run < len(pages) && pages[run] == pages[run-1]+pageSize {
			run++
		}
		size := min(run*pageSize, len(data))
		n, err := transfer(data[:size], pages[0])
		if err != nil {
			return err
		}
		if n != size {
			return io.ErrUnexpectedEOF
		}
		pages, data = pages[run:], data[size:]
	}
	return nil
}

func (d *spillFile) trimEmpty() error {
	if d.next == 0 || d.used() != 0 {
		return nil
	}
	d.free = nil
	d.next = 0
	return d.file.Truncate(0)
}
