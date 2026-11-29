package storage

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
)

// BlockData is one in-memory block holding only the columns requested.
// Columns are indexed by schema column index into fixed-width slices; absent
// columns have nil entries. Slice indexing is safe for concurrent readers
// while a supplemental load writes to a *different* index, which lets
// multiple queries share one block without a map read/write race.
type BlockData struct {
	BlockIdx int
	NumRows  int
	// IntCols/FltCols are indexed by schema column position. A block is
	// created with one slot per schema column so no append ever races.
	IntCols [][]int64
	FltCols [][]float64
}

// Int64 returns the int64 column slice for colIdx (nil if not loaded).
func (b *BlockData) Int64(colIdx int) []int64 {
	if colIdx < 0 || colIdx >= len(b.IntCols) {
		return nil
	}
	return b.IntCols[colIdx]
}

// Float64 returns the float64 column slice for colIdx (nil if not loaded).
func (b *BlockData) Float64(colIdx int) []float64 {
	if colIdx < 0 || colIdx >= len(b.FltCols) {
		return nil
	}
	return b.FltCols[colIdx]
}

// ByteSize is how much memory (and how many bytes were read) this block
// occupies for the columns it holds.
func (b *BlockData) ByteSize(schema *Schema) int {
	n := 0
	for ci := range b.IntCols {
		if b.IntCols[ci] != nil {
			n += b.NumRows * schema.Columns[ci].Width()
		}
	}
	for ci := range b.FltCols {
		if b.FltCols[ci] != nil {
			n += b.NumRows * schema.Columns[ci].Width()
		}
	}
	return n
}

// ReadBlockColumnRegions reads exactly the requested column regions of one
// block file with pread. Nothing is cached by this layer: every call is one
// or more real read syscalls, which lets the engine count physical I/O
// precisely. Files are opened and closed per call so an engine managing many
// tables never holds thousands of descriptors open.
func ReadBlockColumnRegions(dir string, m *Manifest, blockIdx int, colIdxs []int) (*BlockData, int, error) {
	rows := m.BlockRows(blockIdx)
	if rows <= 0 {
		return nil, 0, fmt.Errorf("block %d out of range", blockIdx)
	}
	f, err := os.Open(BlockPath(dir, blockIdx))
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()

	hdr := make([]byte, blockHeaderSize)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		return nil, 0, err
	}
	if binary.LittleEndian.Uint32(hdr[0:4]) != blockMagic {
		return nil, 0, fmt.Errorf("block %d bad magic", blockIdx)
	}
	if int(binary.LittleEndian.Uint64(hdr[6:14])) != rows {
		return nil, 0, fmt.Errorf("block %d row count mismatch", blockIdx)
	}

	numCols := len(m.Schema.Columns)
	data := &BlockData{
		BlockIdx: blockIdx,
		NumRows:  rows,
		IntCols:  make([][]int64, numCols),
		FltCols:  make([][]float64, numCols),
	}
	bytesRead := blockHeaderSize

	for _, ci := range colIdxs {
		if ci < 0 || ci >= len(m.Schema.Columns) {
			return nil, bytesRead, fmt.Errorf("column index %d out of range", ci)
		}
		col := m.Schema.Columns[ci]
		size := rows * col.Width()
		buf := make([]byte, size)
		off := ColumnOffset(m.Schema, rows, ci)
		if n, err := f.ReadAt(buf, off); err != nil {
			return nil, bytesRead, err
		} else if n != size {
			return nil, bytesRead, fmt.Errorf("block %d col %d short read: %d/%d", blockIdx, ci, n, size)
		}
		bytesRead += size
		switch col.Type {
		case ColInt64:
			vals := make([]int64, rows)
			for i := 0; i < rows; i++ {
				vals[i] = int64(binary.LittleEndian.Uint64(buf[i*8:]))
			}
			data.IntCols[ci] = vals
		case ColFloat:
			vals := make([]float64, rows)
			for i := 0; i < rows; i++ {
				vals[i] = math.Float64frombits(binary.LittleEndian.Uint64(buf[i*8:]))
			}
			data.FltCols[ci] = vals
		}
	}
	return data, bytesRead, nil
}
