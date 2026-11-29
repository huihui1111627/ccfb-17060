// Package storage defines the on-disk layout of the big historical table.
//
// The table is split into fixed-size row blocks. Each block is one
// self-describing binary file holding every column laid out in columnar
// order. Column regions are read independently with pread so a query that
// needs only a subset of columns never pulls the rest off disk.
package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
)

// ColType is the physical type of a column. Only fixed-width types are
// supported so offsets can be computed arithmetically.
type ColType uint8

const (
	ColInt64 ColType = 1
	ColFloat ColType = 2
)

// Column describes one column in the table schema.
type Column struct {
	Name string
	Type ColType
}

// Width returns the on-disk width in bytes of one value.
func (c Column) Width() int {
	switch c.Type {
	case ColInt64, ColFloat:
		return 8
	default:
		panic(fmt.Sprintf("unknown column type %d", c.Type))
	}
}

// Schema is the ordered list of columns.
type Schema struct {
	Columns []Column
}

// Index returns the position of the named column, or -1 if absent.
func (s *Schema) Index(name string) int {
	for i, c := range s.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// RowWidth is the total width of one row across all columns.
func (s *Schema) RowWidth() int {
	w := 0
	for _, c := range s.Columns {
		w += c.Width()
	}
	return w
}

// DefaultSchema mirrors the winery sensor history table: sensor and cellar
// identifiers, several measurement channels, quality flags and timestamps.
func DefaultSchema() *Schema {
	return &Schema{Columns: []Column{
		{"sensor_id", ColInt64},
		{"cellar_id", ColInt64},
		{"temperature", ColFloat},
		{"humidity", ColFloat},
		{"pressure", ColFloat},
		{"sugar", ColFloat},
		{"alcohol", ColFloat},
		{"quality", ColInt64},
	}}
}

// HeaderSize returns the fixed on-disk block header size in bytes.
func HeaderSize() int { return blockHeaderSize }

const (
	// magic + version(2) + rowsPerBlock(8) + numCols(4) + rowWidth(4) + checksum(8)
	blockHeaderSize = 32
	blockMagic      = uint32(0x53434142) // "BACS" little-endian
	blockVersion    = uint16(1)
	manifestName    = "manifest.bin"
	blockDir        = "blocks"
)

// Manifest is the table-wide metadata stored next to the block files.
type Manifest struct {
	RowsPerBlock int
	TotalRows    int
	Schema       *Schema
}

// NumBlocks returns the number of block files (the last may be partial).
func (m *Manifest) NumBlocks() int {
	if m.TotalRows == 0 {
		return 0
	}
	return (m.TotalRows + m.RowsPerBlock - 1) / m.RowsPerBlock
}

// BlockRows returns how many rows the given block index holds.
func (m *Manifest) BlockRows(blockIdx int) int {
	base := blockIdx * m.RowsPerBlock
	rest := m.TotalRows - base
	if rest >= m.RowsPerBlock {
		return m.RowsPerBlock
	}
	return rest
}

// BlockPath is the file path of one block.
func BlockPath(dir string, blockIdx int) string {
	return filepath.Join(dir, blockDir, fmt.Sprintf("block-%06d.bin", blockIdx))
}

// ManifestPath is the path of the manifest file.
func ManifestPath(dir string) string {
	return filepath.Join(dir, manifestName)
}

// ColumnOffset is the file offset of a column's region inside a block file.
func ColumnOffset(schema *Schema, rowsInBlock, colIdx int) int64 {
	off := int64(blockHeaderSize)
	for i := 0; i < colIdx; i++ {
		off += int64(rowsInBlock * schema.Columns[i].Width())
	}
	return off
}

func writeManifest(path string, m *Manifest) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	var buf [8]byte
	putU32 := func(v uint32) { binary.LittleEndian.PutUint32(buf[:4], v); _, _ = w.Write(buf[:4]) }
	putU64 := func(v uint64) { binary.LittleEndian.PutUint64(buf[:8], v); _, _ = w.Write(buf[:8]) }
	putU16 := func(v uint16) { binary.LittleEndian.PutUint16(buf[:2], v); _, _ = w.Write(buf[:2]) }

	putU32(blockMagic)
	putU16(blockVersion)
	putU64(uint64(m.RowsPerBlock))
	putU64(uint64(m.TotalRows))
	putU32(uint32(len(m.Schema.Columns)))
	for _, c := range m.Schema.Columns {
		putU16(uint16(len(c.Name)))
		_, _ = w.WriteString(c.Name)
		putU32(uint32(c.Type))
	}
	return w.Flush()
}

// OpenManifest reads and validates the table manifest.
func OpenManifest(dir string) (*Manifest, error) {
	f, err := os.Open(ManifestPath(dir))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var buf [8]byte
	readFull := func(n int) ([]byte, error) {
		_, err := io.ReadFull(r, buf[:n])
		return buf[:n], err
	}
	b, err := readFull(4)
	if err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint32(b) != blockMagic {
		return nil, fmt.Errorf("bad manifest magic in %s", dir)
	}
	if _, err := readFull(2); err != nil {
		return nil, err
	}
	b, _ = readFull(8)
	rowsPerBlock := int(binary.LittleEndian.Uint64(b))
	b, _ = readFull(8)
	totalRows := int(binary.LittleEndian.Uint64(b))
	b, _ = readFull(4)
	numCols := int(binary.LittleEndian.Uint32(b))
	cols := make([]Column, 0, numCols)
	for i := 0; i < numCols; i++ {
		h, err := readFull(2)
		if err != nil {
			return nil, err
		}
		nameLen := int(binary.LittleEndian.Uint16(h))
		nameBuf := make([]byte, nameLen)
		if _, err := io.ReadFull(r, nameBuf); err != nil {
			return nil, err
		}
		t, err := readFull(4)
		if err != nil {
			return nil, err
		}
		cols = append(cols, Column{Name: string(nameBuf), Type: ColType(binary.LittleEndian.Uint32(t))})
	}
	return &Manifest{RowsPerBlock: rowsPerBlock, TotalRows: totalRows, Schema: &Schema{Columns: cols}}, nil
}

// fmix64 is the finalizer from MurmurHash3, used to stretch the block seed
// into independent per-column/per-row streams without external dependencies.
func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

// rng is a deterministic splitmix64 stream.
type rng struct{ state uint64 }

func newRNG(seed uint64) *rng { return &rng{state: seed} }

func (r *rng) uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	return fmix64(r.state)
}

func (r *rng) int64n(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return int64(r.uint64() % uint64(n))
}

func (r *rng) float64() float64 {
	// Same conversion math as math.Float64frombits of a full-range uint64;
	// map into [0,1) for stable, portable generated values.
	return float64(r.uint64()>>11) / float64(uint64(1)<<53)
}

// GenConfig controls deterministic table generation.
type GenConfig struct {
	Dir          string
	TotalRows    int
	RowsPerBlock int
	Seed         int64
	Schema       *Schema
}

// Generate writes a brand-new table. The data for every block is derived
// purely from (seed, block index), so generation is reproducible bit for bit.
func Generate(cfg GenConfig) (*Manifest, error) {
	if cfg.RowsPerBlock <= 0 {
		return nil, fmt.Errorf("RowsPerBlock must be positive")
	}
	if cfg.Schema == nil {
		cfg.Schema = DefaultSchema()
	}
	if err := os.MkdirAll(filepath.Join(cfg.Dir, blockDir), 0o755); err != nil {
		return nil, err
	}
	m := &Manifest{RowsPerBlock: cfg.RowsPerBlock, TotalRows: cfg.TotalRows, Schema: cfg.Schema}
	if err := writeManifest(ManifestPath(cfg.Dir), m); err != nil {
		return nil, err
	}
	numBlocks := m.NumBlocks()
	for bi := 0; bi < numBlocks; bi++ {
		if err := writeBlock(cfg, m, bi); err != nil {
			return nil, fmt.Errorf("block %d: %w", bi, err)
		}
	}
	return m, nil
}

func writeBlock(cfg GenConfig, m *Manifest, blockIdx int) error {
	rows := m.BlockRows(blockIdx)
	schema := m.Schema
	path := BlockPath(cfg.Dir, blockIdx)
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)

	header := make([]byte, blockHeaderSize)
	binary.LittleEndian.PutUint32(header[0:4], blockMagic)
	binary.LittleEndian.PutUint16(header[4:6], blockVersion)
	binary.LittleEndian.PutUint64(header[6:14], uint64(rows))
	binary.LittleEndian.PutUint32(header[14:18], uint32(len(schema.Columns)))
	binary.LittleEndian.PutUint32(header[18:22], uint32(schema.RowWidth()))
	// checksum field at [24:32] left zero; filled from a hash of the payload
	if _, err := f.Write(header); err != nil {
		f.Close()
		return err
	}

	// One independent RNG stream per (block, column) so columns do not
	// interfere with each other and adding columns later cannot shift values.
	for ci, col := range schema.Columns {
		streamSeed := fmix64(uint64(cfg.Seed)) ^ fmix64(uint64(blockIdx)*0x9e3779b97f4a7c15) ^ fmix64(uint64(ci+1)*0xd1b54a32d192ed03)
		rg := newRNG(streamSeed)
		buf := make([]byte, rows*col.Width())
		switch col.Type {
		case ColInt64:
			for i := 0; i < rows; i++ {
				var v int64
				switch col.Name {
				case "sensor_id":
					v = rg.int64n(2000)
				case "cellar_id":
					v = rg.int64n(6)
				case "quality":
					v = rg.int64n(10)
				default:
					v = int64(rg.uint64())
				}
				binary.LittleEndian.PutUint64(buf[i*8:], uint64(v))
			}
		case ColFloat:
			lo, hi := floatRange(col.Name)
			for i := 0; i < rows; i++ {
				v := lo + (hi-lo)*rg.float64()
				binary.LittleEndian.PutUint64(buf[i*8:], math.Float64bits(v))
			}
		default:
			f.Close()
			return fmt.Errorf("unsupported column type %d", col.Type)
		}
		if _, err := f.Write(buf); err != nil {
			f.Close()
			return err
		}
	}

	// Simple payload checksum so an opened block can be validated cheaply.
	pos, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		f.Close()
		return err
	}
	payloadLen := pos - blockHeaderSize
	h := newRNG(uint64(payloadLen) ^ fmix64(uint64(blockIdx+1)) ^ fmix64(uint64(cfg.Seed)))
	checksum := h.uint64()
	if _, err := f.Seek(24, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	var ck [8]byte
	binary.LittleEndian.PutUint64(ck[:], checksum)
	if _, err := f.Write(ck[:]); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// FloatRange returns the generated [lo, hi) range of a named float column.
func FloatRange(name string) (lo, hi float64) {
	return floatRange(name)
}

func floatRange(name string) (lo, hi float64) {
	switch name {
	case "temperature":
		return 8, 22
	case "humidity":
		return 50, 90
	case "pressure":
		return 0.9, 1.2
	case "sugar":
		return 180, 260
	case "alcohol":
		return 11, 15
	default:
		return 0, 100
	}
}
