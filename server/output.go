package main

import "sync"

// defaultOutputLimit is the fallback byte limit for buffers that do not set their own.
const defaultOutputLimit = 4 * 1024 * 1024

// output is a bounded byte tail buffer; offsets always refer to the full byte stream.
type output struct {
	mu    sync.Mutex
	data  []byte
	base  int64
	limit int
}

func (b *output) limitBytes() int {
	if b.limit > 0 {
		return b.limit
	}
	return defaultOutputLimit
}

func (b *output) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	limit := b.limitBytes()
	n := len(p)
	if n >= limit {
		b.base += int64(len(b.data) + n - limit)
		b.data = append(b.data[:0], p[n-limit:]...)
	} else {
		extra := len(b.data) + n - limit
		if extra > 0 {
			copy(b.data, b.data[extra:])
			b.data = b.data[:len(b.data)-extra]
			b.base += int64(extra)
		}
		b.data = append(b.data, p...)
	}
	return n, nil
}

func (b *output) Read(offset int64) ([]byte, int64, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	end := b.base + int64(len(b.data))
	if offset < b.base {
		offset = b.base
	}
	if offset > end {
		offset = end
	}
	return append([]byte(nil), b.data[offset-b.base:]...), offset, end
}

// ReadLimit reads at most limit bytes from offset without copying the entire tail buffer.
// It returns the data, the actual start, the next offset, and the buffer end offset.
func (b *output) ReadLimit(offset int64, limit int) ([]byte, int64, int64, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	end := b.base + int64(len(b.data))
	if offset < b.base {
		offset = b.base
	}
	if offset > end {
		offset = end
	}
	start := int(offset - b.base)
	stop := min(start+limit, len(b.data))
	data := append([]byte(nil), b.data[start:stop]...)
	return data, offset, offset + int64(len(data)), end
}
